"""Targeted simulated APNs alert; default is dry-run, never touches the feed."""
import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
from uuid import UUID, uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))


def eligible(device, station_id, settings):
    return (device['disabled_at'] is None
            and device['environment'] == 'sandbox'
            and device['topic'] == settings.topic
            and station_id in device['station_ids']
            and 'light' in device['severities'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--env-file', type=Path, default=Path('.env'))
    parser.add_argument('--installation-id', type=UUID)
    parser.add_argument('--station-id')
    parser.add_argument('--list-devices', action='store_true')
    parser.add_argument('--send', action='store_true', help='Send ONE real sandbox alert')
    args = parser.parse_args()
    from dotenv import dotenv_values
    import psycopg
    from psycopg.rows import dict_row
    from mooby.worker.apns import APNsSettings, APNsClient, notification_payload
    import re

    values = dotenv_values(args.env_file, interpolate=False)
    client = None
    try:
        # Explicit --send authorizes this test only, without enabling the live sender.
        settings = APNsSettings.from_mapping(values, require_enabled=False)
        if settings.environment != 'sandbox':
            raise ValueError('sandbox required')
        dsn = values.get('MOOBY_PUSH_SENDER_DATABASE_URL', '')
        if not dsn:
            raise ValueError('dedicated sender connection required')
        with psycopg.connect(dsn, connect_timeout=5, row_factory=dict_row,
                             options='-c statement_timeout=3000') as conn:
            conn.execute('SET TRANSACTION READ ONLY')
            if args.list_devices:
                if args.send:
                    raise ValueError('listing cannot send')
                rows = conn.execute('''SELECT installation_id, station_ids, severities
                    FROM notifications.devices WHERE environment='sandbox'
                    AND topic=%s AND disabled_at IS NULL ORDER BY created_at LIMIT 100''',
                    (settings.topic,)).fetchall()
                print(json.dumps({'devices': rows}, default=str))
                return 0
            if not args.installation_id or not args.station_id or not re.fullmatch(
                    r'open-krl:[A-Z0-9]+', args.station_id):
                raise ValueError('installation and valid station required')
            device = conn.execute('''SELECT device_token, environment, topic, station_ids,
                severities, disabled_at FROM notifications.devices WHERE installation_id=%s''',
                (args.installation_id,)).fetchone()
        if device is None:
            print(json.dumps({'status': 'device_not_registered', 'push_sent': False}))
            return 1
        if not eligible(device, args.station_id, settings):
            print(json.dumps({'status': 'skipped_preferences_or_environment', 'push_sent': False}))
            return 0
        if not args.send:
            print(json.dumps({'status': 'eligible_dry_run', 'push_sent': False,
                              'server_url': settings.host}))
            return 0
        event_id = uuid4()
        expiry = datetime.now(timezone.utc) + timedelta(minutes=5)
        payload = json.loads(notification_payload(event_id=event_id, severity='light',
            title='Simulasi gangguan Moobby',
            summary=f'Tes notifikasi {args.station_id}. Bukan gangguan nyata.',
            expires_at=expiry))
        # App must recognize test pushes and avoid looking up this synthetic ID.
        payload.update(type='disruption_test', is_test=True,
                       affected_station_ids=[args.station_id])
        client = APNsClient(settings)
        result = client.send(device_token=device['device_token'], event_id=event_id,
            notification_id=uuid4(), expires_at=expiry,
            payload=json.dumps(payload, ensure_ascii=False).encode())
        print(json.dumps({'status': result.status, 'environment': 'sandbox',
                          'apns_reason': result.apns_reason,
                          'http_status': result.http_status,
                          'apns_accepted': result.status == 'accepted',
                          'device_delivery_verified': None}))
        return 0 if result.status == 'accepted' else 1
    except Exception as exc:
        # Never expose tokens, signing material or connection credentials.
        print(json.dumps({'status': 'test_failed', 'error_type': type(exc).__name__}))
        return 1
    finally:
        if client is not None:
            client.close()


if __name__ == '__main__':
    raise SystemExit(main())
