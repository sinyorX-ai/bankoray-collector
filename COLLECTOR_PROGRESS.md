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

## 2026-12-01 15:49 TR — Canlı analiz/kağıt takip v1 hazırlığı

- Yetki sınırı: yalnızca sinyorX-ai/bankoray-collector değiştirildi. PC collector, Task Scheduler, veritabanı ve diğer repolar değiştirilmedi.
- AGF kaynağı: https://medya-cdn.tjk.org/raporftp/TJKPDF/2026/2026-12-01/CSV/GunlukYarisProgrami/01.12.2026-Adana-GunlukYarisProgrami-TR.csv
- 15:48:14 TR salt okunur çekim: HTTP 200; SHA-256 `6a4df2bb4630a219cf024394ebdfcb18ef6041e418b7a47dcf7bd96bd9405ee8`; 1-9. koşular toplamında at/AGF doluluğu sırasıyla 13/13, 11/11, 12/12, 12/12, 15/15, 13/13, 15/15, 13/13, 18/18. Çekim K4'ün 15:30 başlangıcından sonra, K5'in 16:00 başlangıcından önce alındı; ikinci altılı için program anlık görüntüsüdür, bugünkü yeni collector'ın canlı sinyal kaydı değildir.
- robots.txt isteği HTTP 404 döndü; collector'ın mevcut kuralı 404'ü boş robots politikası olarak ele alıyor. CSV isteği robots kontrolü sonrası 200.
- Aktif eski Actions #46627413067 iptal edilmedi ve aynı concurrency grubunda çalışıyor. Bu nedenle yeni sürüm bugün K5-K9'a paralel başlatılmadı; bugünkü yeni sürüm canlı kapsamı NO_DATA. Eski işin snapshot'ları yeni sinyal/kağıt kayıtları olarak gösterilmeyecek.
- Kod: günlük CSV'den AGF/yolcu numarası/adı/çekilme işareti/altılı başlangıcı ayrıştırma; altılı ilk ayağı başladıktan sonra AGF dondurma; sabit FUSION_EV_V1; ham piyasa havuzları + sinyal örneklerini günlük JSONL'e ekleme; T-25/T-5/T-1 ve doğrulanmış sonuç bildirimleri; T-2 kağıt sinyali ve rapor/KAGIT_TAKIP.md. Sonuç veya final ganyan formatı doğrulanmadığından sonuç/net getiri NO_DATA olarak kalır.
- NTFY_TOPIC secret'ı workflow ortamına bağlandı; telefona tam metin "Bankoray test" gönderen ayrı workflow_dispatch workflow'u eklendi. Gönderim push sonrası tetiklenip Actions sonucu doğrulanacak.
- Test durumu: Python derleme ve 7 birim test geçti; her iki workflow YAML dosyası PyYAML ile parse edildi (12:44Z / 15:44 TR).

## 2026-12-01 15:58 TR — Son kontrol

- Gerçek medya-cdn CSV'si mevcut parser ile tekrar okundu: ADANA, 9 koşu, 122 at, 122 dolu AGF; altılı ilk ayakları K1 14:00 ve K4 15:30.
- Son doğrulama: py_compile başarılı; 9/9 unittest başarılı; collect.yml ve ntfy-test.yml PyYAML parse başarılı; git diff --check temiz.
- Kaynak URL değişkenleri yalnızca medya-cdn.tjk.org, vhs-medya.tjk.org ve vhs-medya-cdn.tjk.org host'larına izin verecek biçimde sınırlandı. Gerçek repo variables host'ları bu üç izinli host ile eşleşti.
- #46627413067 hâlâ in_progress (15:57:51 TR kontrolü); iptal edilmedi. Bugünkü yeni kodlu K5-K9 canlı çalışma bu nedenle başlamadı ve tamamlanmış gibi raporlanmayacak.
- Push sonrası ayrı ntfy-test workflow'u hemen dispatch edilecek; telefona gönderilen test mesajının Actions HTTP sonucu ve TR gönderim zamanı ayrıca kaydedilecek. İlk gerçek yarış sinyali henüz yok; sonraki uygun üretim çalışmasıyla oluşacak.

## 2026-12-01 15:59 TR — Push ve telefon test bildirimi

- Collector değişiklikleri commit edildi ve main'e push edildi: `45d32b3ed1eafaac4b252f050c90a01b63a5f133`.
- ntfy test workflow run: https://github.com/sinyorX-ai/bankoray-collector/actions/runs/46651619750 — success; log kanıtı `NTFY_HTTP=200`.
- İstek metni tam olarak `Bankoray test`; POST tamamlanma zamanı 2026-12-01 15:59:13 TR. Bu, ntfy servisinin kabul kanıtıdır; telefonda kullanıcı tarafından teslim alındığı teyit edilmedi.
- İlk gerçek yarış sinyali bildirimi: henüz yok / NO_DATA. #46627413067 15:59 TR kontrolünde hâlâ in_progress olduğundan aynı concurrency grubunda yeni kodlu koleksiyon bugün K5-K9 penceresine yetiştirilemez. Çalışan iş iptal edilmedi, ikinci collector dispatch'i kuyruğa eklenmedi.
- KAGIT_TAKIP.md veri raporu ilk yeni collector push'unda bankoray-data'ya üretilecek; henüz dosya oluşturulmadı. Hedef bağlantı: https://github.com/sinyorX-ai/bankoray-data/blob/main/rapor/KAGIT_TAKIP.md
