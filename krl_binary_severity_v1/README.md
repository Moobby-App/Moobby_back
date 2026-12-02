
# krl_binary_severity_v1

Paket mandiri biner + severity C=10 balanced. Model dimuat sekali untuk banyak teks.
Python 3.14.3; dependency aktual dipin di requirements-inference.txt.
Instal: python -m pip install -r requirements-inference.txt

## Contoh dari proses Python baru

    import importlib.util
    from pathlib import Path

    folder = Path("/lokasi/paket/krl_binary_severity_v1")
    spec = importlib.util.spec_from_file_location("krl_inference", folder / "inference.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    predictor = module.load_predictor(folder)
    for raw_text in ["KRL tertahan akibat gangguan sinyal.", "Layanan KRL kembali normal."]:
        print(predictor.predict(raw_text))

Tentukan folder paket aktual; paket tidak bergantung cwd atau path komputer pembuat.
load_predictor() tanpa argumen memakai folder inference.py.
Input kosong/spasi menghasilkan ValueError; non-string menghasilkan TypeError.
Teks mentah aplikasi tidak diganti. Biner dan severity mempunyai fitur masing-masing.

## Kontrak

Field biner tetap: score, veto_applied, prediction, threshold.
Threshold 0.6354524185186388; prediction = score >= threshold AND NOT veto.
Severity dan severity_probabilities bernilai None jika negatif, termasuk veto.
Jika positif: light/moderate/heavy; mapping probabilitas mengikuti classes_.
model_version=krl_binary_severity_v1. Keluaran JSON serializable.
Probabilitas severity bukan probabilitas pipeline benar atau confidence terkalibrasi.

## Data, konfigurasi, hasil

Biner adalah salinan utuh krl_binary_v1. Severity TF-IDF kata/karakter dan LogisticRegression:
C=10, balanced, max_iter=2000, solver=lbfgs, random_state=42; rincian di metadata.
Train524: light305/moderate164/heavy55. Tidak memakai171 tanpa label atau632 negatif.
C=10 dibekukan dari OOF sebelum label severity test; bukan bukti optimalitas.
Skor OOF per seed tersedia di metadata.json; lima seed memakai data sama.
Test266: TP113/FP2/FN26/TN125; F1 biner=0.889764.
Severity sendiri n=101: accuracy=0.930693,
Macro-F1=0.870773.
Pipeline n=228: accuracy=0.934211,
Macro-F1=0.876762.
Support severity test: {'light': 56, 'moderate': 36, 'heavy': 9}; cakupan: {'positif_valid': 101, 'positif_kosong': 38, 'positif_tidak_dikenal': 0, 'negatif': 127}.
Nasib heavy (not_disruption=ditolak biner): {'not_disruption': 0, 'light': 4, 'moderate': 0, 'heavy': 5}.
Konvergensi final: 0 peringatan. Precision/recall/F1 tak terdefinisi memakai0.
Classification report dan confusion matrix ada di metadata. Prediksi diagnostik bukan keluaran negatif.

## Batasan dan verifikasi

Test pernah dipakai evaluasi biner dan veto memiliki paparan data; bukan test sepenuhnya independen.
Heavy test hanya9. Precision subset lengkap tidak menilai severity38 positif tanpa label.
Jangan membandingkan langsung dengan baseline lama yang splitnya berbeda.
Tidak ada dataset, ID, atau teks test dalam paket.
Verifikasi Python baru: 266 baris, diskret identik; rtol=1e-08, atol=1e-10.
Hasil verifikasi ada di metadata. Paket siap diintegrasikan setelah verifikasi lulus,
belum terpasang di backend. Tidak ada deployment/API/push/expiry.
