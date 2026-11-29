# Collector Progress

Son güncelleme (TR): 2026-11-29 16:24 +03:00

## Kapsam ve mevcut durum

Yalnızca `sinyorX-ai/bankoray-collector` deposu incelendi. PC collector, Task Scheduler ve DB'lere erişilmedi.

`main` dalındaki mevcut dosyalar kontrol edildi:
- `.github/workflows/collect.yml`: workflow adı `tjk-muhtemel-collector`; `workflow_dispatch` etkin.
- `collector/run_loop.py`: 60 saniyelik checksum döngüsü; yarış başına `timestampDiff`; T-30/T-10/T-5/T-2 için ±60 saniye bucket toleransı ve JSONL'den başlangıçta tekrar kontrolü.
- Veri yolu TR tarihine göre `YYYY/MM/DD.jsonl`; heartbeat `heartbeat/YYYY-MM-DD.json`.
- HTTP tek satır logları ve çevrim özeti mevcut.
- Push işlevi staged `git diff --cached --quiet` ile değişiklik yoksa no-op; 10 dakikalık aralıkla ve çıkışta push; non-fast-forward durumunda pull --rebase ve yeniden push içeriyor.

Bu gereksinimler mevcut kodda bulunduğundan `collect.yml` veya `run_loop.py` için değişiklik yapılmadı.

## Canlı doğrulama engeli

İstenen `gh workflow run tjk-muhtemel-collector` başlatılamadı: bu çalışma ortamında `gh auth status` sonucu GitHub'a giriş yapılmadığını bildirdi. Kullanılabilir GitHub bağlantısı workflow dispatch (Actions write) sağlamıyor. Bu nedenle run başlatılmadı; 3 dakikalık log, 20 dakikalık `bankoray-data` doğrulaması ve ADIM 7 importer `--dry-run` çalıştırması yapılmadı.

Canlı doğrulama bekliyor. Workflow dispatch yetkili bir GitHub oturumundan başlatılınca 403 veya timeout görülürse durdurulmalı.
