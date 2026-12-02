
import importlib.util
import json
import re
from pathlib import Path

import joblib
import numpy as np
import pandas as pd


def severity_features(raw_text, columns):
    # Normalisasi severity sama dengan eksperimen; vectorizer terpisah.
    if not isinstance(raw_text, str):
        raise TypeError("Teks mentah harus berupa string.")
    if not raw_text.strip():
        raise ValueError("Teks mentah tidak boleh kosong atau hanya spasi.")
    text = raw_text.lower()
    text = re.sub(r"https?://\S+|www\.\S+", " ", text)
    text = re.sub(r"@\w+", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    return pd.DataFrame({"text": [text], "text_nospace": [re.sub(r"\s+", "", text)]},
                        columns=columns)


class Predictor:
    def __init__(self, binary, severity, metadata):
        self.binary = binary
        self.severity_model = severity
        self.model_version = str(metadata["model_version"])
        if set(severity.classes_) != set(metadata["severity_classes"]):
            raise ValueError("Kelas model severity berbeda dari metadata.")
        if binary.threshold != metadata["threshold"]:
            raise ValueError("Threshold biner berbeda dari metadata.")

    def predict(self, raw_text):
        result = dict(self.binary.predict(raw_text))
        result.update(severity=None, severity_probabilities=None,
                      model_version=self.model_version)
        if result["prediction"] == 0:
            return result
        features = severity_features(raw_text, self.severity_model.feature_names_in_)
        probabilities = self.severity_model.predict_proba(features)[0]
        if not np.isfinite(probabilities).all() or not np.isclose(probabilities.sum(), 1):
            raise ValueError("Probabilitas severity tidak valid.")
        result["severity"] = str(self.severity_model.predict(features)[0])
        result["severity_probabilities"] = {
            str(label): float(probability)
            for label, probability in zip(self.severity_model.classes_, probabilities)
        }
        return result


def load_predictor(artifact_dir=None):
    folder = Path(__file__).resolve().parent
    if artifact_dir is not None:
        folder = Path(artifact_dir).expanduser().resolve()
    metadata = json.loads((folder / "metadata.json").read_text(encoding="utf-8"))
    binary_path = folder / "binary" / "inference.py"
    spec = importlib.util.spec_from_file_location("_krl_binary_component", binary_path)
    module = importlib.util.module_from_spec(spec)
    # Muat sumber lokal tanpa menulis cache pada komponen biner.
    exec(compile(binary_path.read_text(encoding="utf-8"), str(binary_path), "exec"),
         module.__dict__)
    binary = module.load_predictor(folder / "binary")
    severity = joblib.load(folder / "severity.joblib")
    return Predictor(binary, severity, metadata)
