"""Exact supplied biner+severity inference behind the existing backend contract."""
import hashlib
import importlib.metadata
import io
import json
from pathlib import Path
from types import ModuleType

from .classifier import ClassifierAdapter, ModelArtifactError, ModelPrediction, _LoadedStage, STORAGE_SEVERITY


def load_reference(directory):
    folder=Path(directory)
    manifest=json.loads((folder/'artifact_manifest.json').read_text())
    names=('inference.py','metadata.json','severity.joblib','requirements-inference.txt',
           'binary/inference.py','binary/metadata.json','binary/model.joblib',
           'binary/requirements-inference.txt')
    payloads={name:(folder/name).read_bytes() for name in names}
    for name,payload in payloads.items():
        if hashlib.sha256(payload).hexdigest()!=manifest['sha256'][name]:
            raise ValueError('combined classifier checksum mismatch')
    for package,version in manifest['runtime_requirements'].items():
        if importlib.metadata.version(package)!=version:
            raise RuntimeError('combined classifier dependency mismatch')
    metadata=json.loads(payloads['metadata.json'])
    binary_metadata=json.loads(payloads['binary/metadata.json'])
    if (metadata['model_version']!='krl_binary_severity_v1'
        or set(metadata['severity_classes'])!={'light','moderate','heavy'}
        or set(metadata['four_classes'])!={'not_disruption','light','moderate','heavy'}
        or metadata['threshold']!=binary_metadata['threshold']
        or metadata['threshold']!=manifest['threshold']):
        raise ValueError('combined classifier metadata mismatch')
    for name,digest in metadata['binary_sha256'].items():
        key='binary/'+name
        if key in payloads and hashlib.sha256(payloads[key]).hexdigest()!=digest:
            raise ValueError('binary source component mismatch')
    modules=[]
    for name in ('binary/inference.py','inference.py'):
        module=ModuleType('mooby_verified_'+name.replace('/','_'))
        module.__file__=str(folder/name)
        exec(compile(payloads[name],module.__file__,'exec'),module.__dict__)
        modules.append(module)
    import joblib
    binary=joblib.load(io.BytesIO(payloads['binary/model.joblib']))
    severity=joblib.load(io.BytesIO(payloads['severity.joblib']))
    if set(binary.classes_)!={0,1} or any(
        set(model.feature_names_in_)!={'text','text_nospace'} for model in (binary,severity)):
        raise ValueError('unexpected model input/output contract')
    predictor=modules[1].Predictor(modules[0].Predictor(binary,metadata['threshold']),severity,metadata)
    return predictor,modules[1].severity_features,manifest


def raw_input(text):
    if not isinstance(text,str):raise TypeError('Input must be a string.')
    if not text.strip():raise ValueError('Tweet cannot be empty.')
    return text


class BinarySeverityAdapter(ClassifierAdapter):
    uses_probability_thresholds=False
    uses_keyword_prefilter=False

    @classmethod
    def load(cls, artifact_dir):
        try:
            predictor,features,manifest=load_reference(artifact_dir)
            obj=cls(_LoadedStage(predictor.binary,manifest['sha256']['binary/model.joblib']),
                    _LoadedStage(predictor.severity_model,manifest['sha256']['severity.joblib']),
                    'krl_binary_severity_v1')
            obj.reference=predictor;obj.features=features
            return obj
        except Exception as exc:
            return cls(_LoadedStage(None,None,type(exc).__name__),
                       _LoadedStage(None,None,type(exc).__name__),'krl_binary_severity_v1:unavailable')

    def predict_relevance(self,raw_text):
        text=raw_input(raw_text)
        if self.stage1.estimator is None:raise ModelArtifactError('binary model unavailable')
        try:
            result=self.stage1.estimator.predict(text)
            label='disruption' if result['prediction']==1 else 'not_disruption'
            return ModelPrediction(label,None,None,f'{self.version}:relevance',self.stage1.digest,
                model_label=label,raw_score=result['score'],decision_threshold=result['threshold'],
                veto_applied=result['veto_applied'])
        except Exception as exc:
            raise ModelArtifactError('binary inference failed') from exc

    def predict_severity(self,raw_text):
        text=raw_input(raw_text)
        if self.stage2.estimator is None:raise ModelArtifactError('severity model unavailable')
        try:
            features=self.features(text,self.stage2.estimator.feature_names_in_)
            label=str(self.stage2.estimator.predict(features)[0])
            return ModelPrediction(STORAGE_SEVERITY[label],None,None,f'{self.version}:severity',
                                   self.stage2.digest,model_label=label)
        except Exception as exc:
            raise ModelArtifactError('severity inference failed') from exc

    def predict(self,raw_text):
        text=raw_input(raw_text)
        if self.predict_relevance(text).label=='not_disruption':
            return {'prediction':'not_disruption','is_disruption':False}
        return {'prediction':self.predict_severity(text).model_label,'is_disruption':True}

    def predict_many(self,raw_texts):
        if not isinstance(raw_texts,(list,tuple)):raise TypeError('Batch must be a list or tuple.')
        texts=[raw_input(text) for text in raw_texts]
        return [self.predict(text) for text in texts]
