# Deployment ke EC2 (AWS Academy Learner Lab)

Panduan ini menjalankan seluruh sistem (Kafka, Jaeger v2, Order Service, Notification Service) pada **satu instans EC2 `t3.medium` dengan Amazon Linux 2023** menggunakan Docker Compose profil `app` (rancangan bagian 14). Pengujian di EC2 dibatasi pada skenario inti A dan E (serta G sebagai korelasi log).

| Berkas | Fungsi |
|---|---|
| `setup-ec2.sh` | Memasang Docker, plugin Compose dan Buildx, *swap*, mengambil repositori, membuat `infra/.env` (`DEPLOYMENT_ENV=aws`), lalu `docker compose --profile app up -d --build` dan menunggu `GET /healthz`. Idempoten: aman dijalankan ulang kapan saja. |
| `verify-ec2.sh` | Mengirim pesanan skenario A dan E, lalu memeriksa hierarki *span* di Jaeger, log JSON, dan isi DLQ. Mencetak `PASS`/`FAIL`. |

## 1. Menyiapkan instans

Mulai lab di Learner Lab (*Start Lab*), tunggu indikator berwarna hijau, lalu buka *AWS Console*.

### 1.1 Melalui AWS Console

1. **EC2 → Launch instance**
   - *Name*: `ppls-tracing`
   - *AMI*: Amazon Linux 2023 (x86_64)
   - *Instance type*: `t3.medium` (bila tidak tersedia di Learner Lab, `t3.small` dengan RAM 2 GiB juga cukup: *swap* 2 GB dibuat otomatis dan telah diuji)
   - *Key pair*: `vockey` (kunci privatnya diunduh dari *AWS Details* → *Download PEM*, berkas `labsuser.pem`)
   - *Storage*: 20 GiB gp3
2. **Security group** (buat baru, misalnya `ppls-tracing-sg`). Batasi sumber ke IP publik laptop Anda (pilih *My IP*):

| Port | Keperluan |
|---|---|
| 22 | SSH |
| 5000 | Order Service (`POST /orders`) |
| 16686 | Jaeger UI |

Port 9092 (Kafka) dan 4317 (OTLP) **tidak** dibuka; keduanya hanya dipakai dari dalam instans. Bila port 5000 dan 16686 tidak dibuka, Jaeger UI tetap dapat diakses melalui *tunnel* SSH:

```bash
ssh -i labsuser.pem -N -L 16687:localhost:16686 ec2-user@<PUBLIC_IP>   # lalu buka http://localhost:16687
```

### 1.2 Alternatif: AWS CLI (terminal Learner Lab)

Perintah berikut belum diuji di Learner Lab; gunakan AWS Console bila ada izin yang ditolak. `MY_IP` harus berisi IP publik **laptop** Anda (buka https://checkip.amazonaws.com di browser laptop), bukan IP terminal Learner Lab.

```bash
MY_IP=203.0.113.10   # ganti dengan IP publik laptop
VPC=$(aws ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
SG=$(aws ec2 create-security-group --group-name ppls-tracing-sg --description "PPLS tracing" \
      --vpc-id "$VPC" --query GroupId --output text)
for port in 22 5000 16686; do
  aws ec2 authorize-security-group-ingress --group-id "$SG" --protocol tcp --port "$port" --cidr "$MY_IP/32"
done
AMI=$(aws ssm get-parameter --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64 \
      --query Parameter.Value --output text)
aws ec2 run-instances --image-id "$AMI" --instance-type t3.medium --key-name vockey \
  --security-group-ids "$SG" \
  --block-device-mappings '[{"DeviceName":"/dev/xvda","Ebs":{"VolumeSize":20,"VolumeType":"gp3"}}]' \
  --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=ppls-tracing}]' \
  --query 'Instances[0].InstanceId' --output text
```

Catat *Public IPv4 address* instans (berubah setiap kali instans di-*stop*/*start*).

## 2. Menyalin repositori ke instans

Repositori GitHub bersifat **privat**, sehingga instans tidak dapat melakukan `git clone` tanpa kredensial. Pilih salah satu cara.

### Cara A (disarankan): salin dari laptop dengan `scp`

Tidak memerlukan token. Dari akar repositori di laptop, buat arsip berisi berkas yang di-*commit* saja, lalu salin dan jalankan. Bash:

```bash
git archive --format=tar.gz -o ppls.tar.gz HEAD
scp -i labsuser.pem ppls.tar.gz ec2-user@<PUBLIC_IP>:~
ssh -i labsuser.pem ec2-user@<PUBLIC_IP>
```

PowerShell (OpenSSH bawaan Windows 10/11):

```powershell
git archive --format=tar.gz -o ppls.tar.gz HEAD
scp -i labsuser.pem ppls.tar.gz ec2-user@<PUBLIC_IP>:~
ssh -i labsuser.pem ec2-user@<PUBLIC_IP>
```

Bila `ssh` menolak kunci karena izin berkas terlalu terbuka: di bash jalankan `chmod 400 labsuser.pem`; di PowerShell jalankan `icacls labsuser.pem /inheritance:r /grant:r "$($env:USERNAME):R"`.

Di instans:

```bash
sudo mkdir -p /opt/ppls-observability-tracing
sudo tar -xzf ~/ppls.tar.gz -C /opt/ppls-observability-tracing
sudo bash /opt/ppls-observability-tracing/deploy/setup-ec2.sh
```

Untuk memperbarui ke versi baru, ulangi ketiga langkah tersebut (berkas lama ditimpa; `infra/.env` yang sudah ada dipertahankan).

### Cara B: `git clone` dengan token baca-saja

Buat *fine-grained personal access token* di GitHub (*Settings → Developer settings → Personal access tokens → Fine-grained tokens*): *Repository access* hanya `ppls-observability-tracing`, *Permissions → Contents: Read-only*, masa berlaku singkat (misalnya 7 hari). Hapus token setelah tugas selesai.

Salin `setup-ec2.sh` ke instans (`scp -i labsuser.pem deploy/setup-ec2.sh ec2-user@<PUBLIC_IP>:~`), lalu di instans:

```bash
read -rs GITHUB_TOKEN && export GITHUB_TOKEN   # tempel token, tekan Enter (tidak tampil di layar)
sudo --preserve-env=GITHUB_TOKEN bash ~/setup-ec2.sh
unset GITHUB_TOKEN
```

Token hanya diteruskan ke `git` melalui *environment variable* dan tidak tersimpan di `.git/config`, berkas lain, maupun riwayat *shell*. Pada eksekusi berikutnya, skrip melakukan `git fetch` dan `reset --hard` ke `origin/main` (atur `REPO_REF` untuk *branch*/*tag* lain), sehingga token diperlukan lagi; gunakan `SKIP_GIT_UPDATE=1` untuk memakai *checkout* yang sudah ada.

Token **tidak** disarankan diletakkan di *user data* EC2, karena *user data* dapat dibaca melalui *console* dan *instance metadata*.

## 3. Hasil yang diharapkan dari `setup-ec2.sh`

Eksekusi pertama memakan waktu ±5 menit (pemasangan paket dan *build* image). Setiap langkah mencetak log `[setup-ec2]`, misalnya:

```
[setup-ec2] ... installing packages: docker git jq
[setup-ec2] ... installing docker-compose from https://github.com/docker/compose/releases/download/v5.8.1/...
[setup-ec2] ... Docker Compose version v5.8.1, github.com/docker/buildx v0.39.1
[setup-ec2] ... creating 2048 MB swap file
[setup-ec2] ... infra/.env: DEPLOYMENT_ENV=aws FAILURE_RATE=0
[setup-ec2] ... docker compose --profile app up -d --build (first build takes a few minutes)
[setup-ec2] ... deployment ready

  Order Service : http://<PUBLIC_IP>:5000/orders   (health: /healthz)
  Jaeger UI     : http://<PUBLIC_IP>:16686
```

Pada eksekusi ulang, langkah yang sudah selesai dilewati (`already installed`, `already active`) dan kontainer yang tidak berubah tidak dibuat ulang.

| Variabel | Bawaan | Keterangan |
|---|---|---|
| `APP_DIR` | `/opt/ppls-observability-tracing` | Lokasi repositori |
| `REPO_URL`, `REPO_REF` | URL GitHub, `main` | Sumber `git clone`/`fetch` (cara B) |
| `GITHUB_TOKEN` | — | Token baca-saja untuk repositori privat (cara B) |
| `SKIP_GIT_UPDATE` | `0` | `1`: jangan `fetch`/`reset` *checkout* yang ada |
| `SWAP_SIZE_MB` | `2048` | Ukuran *swap file*; `0` untuk menonaktifkan |
| `HEALTH_TIMEOUT_S` | `300` | Batas waktu menunggu `GET /healthz` |
| `APP_USER` | `ec2-user` | Pemilik `APP_DIR`; ditambahkan ke grup `docker` |

Versi plugin dikunci (Compose v5.8.1, Buildx v0.39.1) dan diverifikasi dengan SHA-256 sebelum dipasang. Nilai lain di `infra/.env` (misalnya `FAILURE_RATE`) dapat diubah, lalu skrip dijalankan ulang agar kontainer dibuat ulang dengan konfigurasi baru.

## 4. Verifikasi skenario A dan E

Keluar lalu masuk kembali melalui SSH sekali agar keanggotaan grup `docker` berlaku (atau gunakan `sudo`), kemudian:

```bash
bash /opt/ppls-observability-tracing/deploy/verify-ec2.sh
```

Skrip mengirim tiga pesanan (A valid, E1 `amount: -1`, E2 tanpa `item`) dan menampilkan:

1. tabel *span* setiap *trace* (nama, *kind*, layanan, status, induk, jumlah *exception event*) beserta tautan Jaeger UI;
2. log JSON Notification Service dengan `trace_id` dan `span_id`;
3. isi DLQ beserta *header* `traceparent` dan `x-error-*`;
4. hasil pemeriksaan `PASS`/`FAIL`; kode keluar 0 bila seluruh pemeriksaan lulus.

Skrip ini telah diuji pada instans EC2 `t3.small` (Amazon Linux 2023, x86_64) di Learner Lab: eksekusi pertama ±2,5 menit, eksekusi ulang ±12 detik tanpa membuat ulang kontainer, dan seluruh pemeriksaan `verify-ec2.sh` `PASS`. Penggunaan memori setelah verifikasi ±830 MiB dari 1,9 GiB, *swap* belum terpakai. Tautan Jaeger pada keluaran memakai `localhost`; buka dari laptop dengan mengganti `localhost` menjadi IP publik instans, misalnya `http://<PUBLIC_IP>:16686/trace/<trace_id>`. Dari laptop, pesanan juga dapat dikirim langsung ke `http://<PUBLIC_IP>:5000/orders` dengan `curl` atau `Invoke-RestMethod` seperti pada README utama.

## 5. Catatan operasional

- **Data bersifat sementara.** Jaeger menyimpan *trace* di memori dan data Kafka tidak memakai *volume*. Ambil tangkapan layar dan ekspor JSON *trace* (tombol *Download* di Jaeger UI, atau `curl http://localhost:16686/api/v3/traces/<trace_id>`) dalam sesi yang sama dengan pengujian.
- **Sesi lab berakhir.** Saat sesi Learner Lab berakhir, instans dihentikan. Setelah lab dimulai lagi dan instans di-*start*, Docker dan kontainer berjalan kembali secara otomatis (`restart: unless-stopped`), tetapi IP publik berubah dan *trace* lama hilang. Bila *sandbox* di-*reset*, ulangi dari langkah 1; skrip dapat dijalankan dari awal.
- **Log dan status:**
  ```bash
  cd /opt/ppls-observability-tracing
  docker compose -f infra/docker-compose.yml --profile app ps
  docker compose -f infra/docker-compose.yml logs -f notification-service
  ```
- **Menghentikan:** `docker compose -f infra/docker-compose.yml --profile app down` (menghapus kontainer beserta seluruh pesan dan *trace*). Hentikan atau *terminate* instans setelah pengujian agar kredit lab tidak terpakai.
