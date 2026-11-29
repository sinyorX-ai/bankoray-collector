# Collector Progress

Son güncelleme (TR): 2026-11-29 16:27 +03:00

## Kapsam ve uygulama

Yalnızca `sinyorX-ai/bankoray-collector` deposunda işlem yapıldı. PC collector, Task Scheduler ve DB'lere erişilmedi.

`main` dalındaki mevcut dosyalar kontrol edildi:
- `.github/workflows/collect.yml`: workflow adı `tjk-muhtemel-collector`; `workflow_dispatch` etkin.
- `collector/run_loop.py`: 60 saniyelik checksum döngüsü; koşu başına `timestampDiff`; T-30/T-10/T-5/T-2 için ±60 saniye tolerans ve başlangıçta JSONL'den yazılmış bucket'ları yükleme.
- TR tarihine göre JSONL ve heartbeat yolları.
- HTTP tek satırları ve her çevrimde özet.
- No-op diff kontrolü; 10 dakikalık ve çıkışta push; çakışmada pull --rebase ve yeniden push.

İstenen kod davranışları zaten mevcut olduğundan `collect.yml` ve `collector/run_loop.py` değiştirilmedi.

## Canlı çalışma ve veri doğrulaması

GitHub Actions'ta `tjk-muhtemel-collector` #3 çalışması, run ID `46263505211`, 2026-11-29 15:40:40 TR'de başlamış ve bu kontrol sırasında `in_progress` görünüyordu.

`bankoray-data` salt okunur olarak kontrol edildi:
- `2026/11/29.jsonl` mevcut; 5,289 bayt ve 4 geçerli GHA_COLLECTOR JSONL satırı.
- `heartbeat/2026-11-29.json` son görülen güncellemesi 16:23:59 TR: run ID #3, 44 döngü, 17 koşu, 4 yazılmış bucket, sıradaki `IZMIR-5` (o anda 6.48 dakika).
- GitHub Actions botunun heartbeat değişikliklerine ait push commitleri 16:01:59, 16:12:59 ve 16:23:59 TR'de mevcut; JSONL dosyasına ait başarılı commitler de mevcut. Böylece yazma izni ve tekrarlı push doğrulandı.

GitHub web görünümünde loglar oturum açmadan gösterilmedi; çalışan job log uç noktası da o anda kullanılabilir bir log arşivi döndürmedi. Bu nedenle ilk 3 dakikanın checksum HTTP satırı/200 kodu ve canlı log ekran görüntüsü doğrulanamadı. JSONL ve heartbeat verileri TJK market verisinin alındığını gösteriyor; fakat bu kayıtlar checksum HTTP kodunu tek başına kanıtlamaz.

ADIM 7 importer `--dry-run` henüz çalıştırılmadı.
