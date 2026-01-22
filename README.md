# Systemd Services Backup

Backup file systemd service & timer dari Raspberry Pi.

## Daftar Service
- influxd.service → InfluxDB service
- internet-watchdog.service → monitor koneksi internet
- socomec.service → baca power meter Socomec
- socomec-watchdog.service → restart socomec jika error

## Daftar Timer
- socomec.timer
- socomec-watchdog.timer

## Lokasi Asli
/etc/systemd/system/
