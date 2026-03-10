from sqlalchemy.orm import Session, aliased
from database import SessionLocal
from sqlalchemy import and_, or_
from typing import *
from fastapi import Request, UploadFile, HTTPException, status
import models, schemas
import boto3
import jwt
from datetime import datetime
import requests
import math
import random
import asyncio
from pathlib import Path
from resources import ResourceManager

import aio_pika


def convert_to_datetime(date_string):
    if date_string is None:
        return datetime.now()
    if not date_string.strip():
        return datetime.now()
    if "T" in date_string:
        try:
            return datetime.fromisoformat(date_string.replace("Z", "+00:00"))
        except ValueError:
            date_part = date_string.split("T")[0]
            try:
                return datetime.strptime(date_part, "%Y-%m-%d")
            except ValueError:
                return datetime.now()
    else:
        # Try to determine format based on first segment
        parts = date_string.split("-")
        if len(parts[0]) == 4:
            # Likely YYYY-MM-DD format
            try:
                return datetime.strptime(date_string, "%Y-%m-%d")
            except ValueError:
                return datetime.now()

        # Try DD-MM-YYYY format
        try:
            return datetime.strptime(date_string, "%d-%m-%Y")
        except ValueError:
            return datetime.now()

        # Fallback: try YYYY-MM-DD if not already tried
        if len(parts[0]) != 4:
            try:
                return datetime.strptime(date_string, "%Y-%m-%d")
            except ValueError:
                return datetime.now()

        return datetime.now()


async def get_emp1(request: Request, db: Session, resources: ResourceManager):

    query = db.query(models.Emp1)

    emp1_all = query.all()
    emp1_all = [new_data.to_dict() for new_data in emp1_all] if emp1_all else emp1_all

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"emp1_all": emp1_all},
    }
    return res


async def get_emp1_id(
    request: Request, db: Session, resources: ResourceManager, id: Union[int, float]
):

    query = db.query(models.Emp1)
    query = query.filter(and_(models.Emp1.id == id))

    emp1_one = query.first()

    emp1_one = (
        (emp1_one.to_dict() if hasattr(emp1_one, "to_dict") else vars(emp1_one))
        if emp1_one
        else emp1_one
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"emp1_one": emp1_one},
    }
    return res


async def post_emp1(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PostEmp1,
):
    id: Union[int, float] = raw_data.id
    email: str = raw_data.email
    password: str = raw_data.password

    record_to_be_added = {"id": id, "email": email, "password": password}
    new_emp1 = models.Emp1(**record_to_be_added)
    db.add(new_emp1)
    db.commit()
    db.refresh(new_emp1)
    emp1_inserted_record = new_emp1.to_dict()

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"emp1_inserted_record": emp1_inserted_record},
    }
    return res


async def put_emp1_id(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PutEmp1Id,
):
    id: Union[int, float] = raw_data.id
    email: str = raw_data.email
    password: str = raw_data.password

    query = db.query(models.Emp1)
    query = query.filter(and_(models.Emp1.id == id))
    emp1_edited_record = query.first()

    if emp1_edited_record:
        for key, value in {"id": id, "email": email, "password": password}.items():
            setattr(emp1_edited_record, key, value)

        db.commit()

        db.refresh(emp1_edited_record)

        emp1_edited_record = (
            emp1_edited_record.to_dict()
            if hasattr(emp1_edited_record, "to_dict")
            else vars(emp1_edited_record)
        )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"emp1_edited_record": emp1_edited_record},
    }
    return res


async def delete_emp1_id(
    request: Request, db: Session, resources: ResourceManager, id: Union[int, float]
):

    query = db.query(models.Emp1)
    query = query.filter(and_(models.Emp1.id == id))

    record_to_delete = query.first()
    if record_to_delete:
        db.delete(record_to_delete)
        db.commit()
        emp1_deleted = record_to_delete.to_dict()
    else:
        emp1_deleted = record_to_delete

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"emp1_deleted": emp1_deleted},
    }
    return res


async def post_worker(
    request: Request,
    db: Session,
    resources: ResourceManager,
    raw_data: schemas.PostWorker,
):
    id: Union[int, float] = raw_data.id
    email: str = raw_data.email
    password: str = raw_data.password

    # Job Create - push payload to queue (credentials from resource or env)
    import os
    import json
    import logging

    logger = logging.getLogger(__name__)
    try:

        logger.info(
            f"[JOB_QUEUE_RUNTIME] Fetching queue credentials for resource_id='resource_queue_227474d973b24c3ebe0973fc2b726d66'"
        )
        mq_resource_info = resources.get_resource_by_alias(
            "resource_queue_227474d973b24c3ebe0973fc2b726d66"
        )
        mq_credentials = mq_resource_info["credentials"]
        logger.info(
            f"[JOB_QUEUE_RUNTIME] Resource info: is_platform_provisioned={mq_resource_info.get('is_platform_provisioned')}"
        )
        logger.info(
            f"[JOB_QUEUE_RUNTIME] Credentials keys present: {list(mq_credentials.keys()) if mq_credentials else 'NO_CREDENTIALS'}"
        )
        mq_host = mq_credentials.get("host", "localhost")
        mq_port = int(mq_credentials.get("port", 5672))
        mq_username = mq_credentials.get(
            "username", mq_credentials.get("user", "guest")
        )
        mq_password = mq_credentials.get("password", "guest")
        mq_vhost = mq_credentials.get("vhost", "/")
        mq_ssl = mq_credentials.get("ssl", False)
        logger.info(
            f"[JOB_QUEUE_RUNTIME] Using credentials: host={mq_host}, port={mq_port}, username={mq_username}, vhost={mq_vhost}, ssl={mq_ssl}"
        )

        # Use amqps:// protocol for SSL connections
        mq_protocol = "amqps" if mq_ssl else "amqp"
        # Strip leading slash from vhost (CloudAMQP vhosts like '/pcrbjpql' should become 'pcrbjpql')
        import urllib.parse

        mq_vhost_clean = mq_vhost.lstrip("/") if mq_vhost else ""
        mq_vhost_encoded = urllib.parse.quote(mq_vhost_clean, safe="")
        mq_url = f"{mq_protocol}://{mq_username}:{mq_password}@{mq_host}:{mq_port}/{mq_vhost_encoded}"
        mq_url_masked = (
            f"{mq_protocol}://{mq_username}:***@{mq_host}:{mq_port}/{mq_vhost_encoded}"
        )
        logger.info(f"[JOB_QUEUE_RUNTIME] Connecting to: {mq_url_masked}")
        import aio_pika
        import ssl as ssl_module

        # Create SSL context for amqps:// connections
        if mq_ssl:
            ssl_context = ssl_module.create_default_context()
            # For production, you should verify certificates. For CloudAMQP and similar services, default context works.
            logger.info(
                f"[JOB_QUEUE_RUNTIME] Using SSL/TLS connection with certificate verification"
            )
            mq_connection = await aio_pika.connect_robust(
                mq_url, ssl_context=ssl_context
            )
        else:
            mq_connection = await aio_pika.connect_robust(mq_url)
        async with mq_connection:
            mq_channel = await mq_connection.channel()
            mq_queue = await mq_channel.declare_queue(
                "queue_resource_queue_227474d973b24c3ebe0973fc2b726d66", durable=True
            )
            # Payload: built from payloadFields with correct types, or single form param (legacy)

            payload_value = {"id": int(id), "email": email, "password": password}

            await mq_channel.default_exchange.publish(
                aio_pika.Message(
                    json.dumps(payload_value).encode(),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key="queue_resource_queue_227474d973b24c3ebe0973fc2b726d66",
            )
        jhfgjhkxg = {
            "success": True,
            "job_name": "test1234",
            "queue": "queue_resource_queue_227474d973b24c3ebe0973fc2b726d66",
        }
    except Exception as e:
        jhfgjhkxg = {
            "success": False,
            "error": str(e),
            "job_name": "test1234",
            "queue": "queue_resource_queue_227474d973b24c3ebe0973fc2b726d66",
        }

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"jhfgjhkxg": jhfgjhkxg},
    }
    return res
