#!/bin/bash

# --wait-for-client 

if [ "$ENV_NAME" != "production" ]; then
  uv run debugpy --listen 0.0.0.0:5678 -m gunicorn --config gunicorn.conf.py main:app --reload
else
  uv run gunicorn --config gunicorn.conf.py main:app 
fi