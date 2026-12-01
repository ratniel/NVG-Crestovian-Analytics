"""Prepare local server settings without replacing existing values."""

import base64
import os
from pathlib import Path
import secrets
import tempfile
from urllib.parse import quote


def prepare_environment(root):
    environment_path = root / '.env'
    template_path = root / '.env.example'
    text = environment_path.read_text() if environment_path.exists() else template_path.read_text()
    lines = text.splitlines()
    values = {}
    positions = {}
    for position, line in enumerate(lines):
        key, separator, value = line.strip().removeprefix('export ').partition('=')
        if not separator or key.startswith('#'):
            continue
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        values[key] = value
        positions[key] = position

    defaults = {
        'POSTGRES_USER': 'airflow',
        'POSTGRES_PASSWORD': secrets.token_urlsafe(32),
        'AIRFLOW_USER': 'admin',
        'AIRFLOW_PASSWORD': secrets.token_urlsafe(32),
        'AIRFLOW_FERNET_KEY': base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
        'AIRFLOW_WEBSERVER_SECRET_KEY': secrets.token_urlsafe(32),
    }
    for key, value in defaults.items():
        if not values.get(key):
            values[key] = value
            if key in positions:
                lines[positions[key]] = key + '=' + value
            else:
                lines.append(key + '=' + value)

    username = quote(values['POSTGRES_USER'], safe='')
    password = quote(values['POSTGRES_PASSWORD'], safe='')
    database_url = f'postgresql://{username}:{password}@127.0.0.1:5432/airflow'
    container_url = f'postgresql://{username}:{password}@postgres:5432/airflow'
    database_settings = {
        'DATABASE_URL': database_url,
        'SCHEMA_DATABASE_URL': database_url,
        'TEST_DATABASE_URL': database_url,
        'COMPOSE_DATABASE_URL': container_url,
        'AIRFLOW_DATABASE_URL': container_url.replace('postgresql://', 'postgresql+psycopg2://', 1),
    }
    for key, value in database_settings.items():
        if not values.get(key):
            line = key + '=' + value
            if key in positions:
                lines[positions[key]] = line
            else:
                lines.append(line)

    with tempfile.NamedTemporaryFile(mode='w', dir=root, prefix='.env.', delete=False) as temporary:
        temporary.write('\n'.join(lines) + '\n')
        temporary_path = Path(temporary.name)
    os.replace(temporary_path, environment_path)
    environment_path.chmod(0o600)


if __name__ == '__main__':
    prepare_environment(Path(__file__).resolve().parents[1])
    print('Local settings are ready in .env.')
