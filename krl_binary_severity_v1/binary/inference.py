import json
import re
from pathlib import Path
import joblib
import numpy as np
import pandas as pd

normal = "normalkembali|kembalinormal|beroperasinormal|berjalannormal|berfungsinormal|"

def normalize_text(value):
    text = str(value).lower() if pd.notna(value) else ""
    text = re.sub(r"https?://\S+|www\.\S+", " ", text)
    text = re.sub(r"@\w+", " ", text)
    return re.sub(r"\s+", " ", text).strip()

def cek_veto_b9(teks):
    kecil = teks.lower()
    rapat = re.sub(r"\s+", "", kecil)
    irr = re.search(r"\b(?:agar|segera|secepatnya|tunggu|akan|belum)\b|jam (?:operasional|layanan)", kecil)
    normal_teks = re.search(normal + "dilayaninormal|terpantaunormal", rapat)
    sisa_teks = re.search("urai(?:an|kan)?kepadatan|kecepatanterbatas|masihmengalami"
                          "|belum(?:kembali)?normal", rapat)
    return bool(normal_teks and not irr and not sisa_teks)

class Predictor:
    def __init__(self, model, threshold):
        self.model = model
        self.threshold = float(threshold)
        kelas = np.flatnonzero(model.classes_ == 1)
        if len(kelas) != 1:
            raise ValueError("Kelas positif 1 harus muncul tepat sekali pada model.")
        self.positif = int(kelas[0])

    def features(self, teks):
        if not isinstance(teks, str):
            raise TypeError("Teks mentah harus berupa string.")
        if not teks.strip():
            raise ValueError("Teks mentah tidak boleh kosong atau hanya spasi.")
        text = normalize_text(teks)
        data = {"text": [text], "text_nospace": [re.sub(r"\s+", "", text)]}
        return pd.DataFrame(data, columns=self.model.feature_names_in_)

    def predict(self, raw_text):
        score = float(self.model.predict_proba(self.features(raw_text))[0, self.positif])
        veto = cek_veto_b9(raw_text)
        return dict(score=score, veto_applied=veto, threshold=self.threshold,
                    prediction=int(score >= self.threshold and not veto))


def load_predictor(artifact_dir=None):
    folder = Path(__file__).resolve().parent
    if artifact_dir is not None:
        folder = Path(artifact_dir).expanduser().resolve()
    metadata = json.loads((folder / "metadata.json").read_text(encoding="utf-8"))
    return Predictor(joblib.load(folder / "model.joblib"), metadata["threshold"])
