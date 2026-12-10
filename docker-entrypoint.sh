#!/bin/sh
set -e

python -c "from app import lazy_init; lazy_init()"

exec gunicorn --bind 0.0.0.0:5000 --workers 2 --timeout 120 app:app