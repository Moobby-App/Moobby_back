# KRL Binary v1

Model biner gangguan KRL tanpa severity. Gunakan versi Python di metadata dan
dependensi di `requirements-inference.txt`. Inferensi tidak membutuhkan internet,
dataset, embedding, atau notebook.

```python
import sys
folder = "/path/absolut/ke/artifacts/krl_binary_v1"
sys.path.insert(0, folder)
from inference import load_predictor

predictor = load_predictor(folder)
print(predictor.predict("Perjalanan KRL tertahan di Stasiun Manggarai."))
```

`score` adalah skor mentah kelas 1 yang belum terbukti terkalibrasi.
`veto_applied` menunjukkan status veto N. `prediction` adalah label biner.
`threshold` dikunci dari OOF sebelum evaluasi test.
Input bukan string menimbulkan TypeError. Teks kosong atau spasi menimbulkan ValueError.

Label 1 berarti tentang KRL Commuter Line dan ada dampak perjalanan.
Model dilatih pada 1.327 baris train. Test lama: TP=113, FP=2, FN=26, TN=125.
Test kurang mirip train: TP=67, FP=2, FN=26, TN=87.
Sebagian teks test mirip train. Veto dikembangkan dengan paparan seluruh data.
Pengujian independen membutuhkan data baru.

Muat joblib hanya dari sumber yang dipercaya. Deserialisasi dapat menjalankan kode.
