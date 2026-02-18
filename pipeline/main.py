"""
Pipeline Base Module
===================
Abstract base classes for all pipeline components.
"""
from abc import ABC,abstractmethod
from typing import Any, Optional 
from datetime import datetime
import uuid
class Piplinestage (ABC):
    """Abstract base class for all pipeline stages."""
    def __init__(self, name: Optional[str] = None):
        self.name = name
        self.stage_id=str(uuid.uuid4())
        self.stage_name=self.__class__.__name__
        self.created_at=datetime.now()
        self.matrics={}
        @abstractmethod
        def process(self,data:Any)->Any:
            pass
        def get_metries(self)->dict:
            return self.matrics.copy()
        def __str__(self):
            return f"{self.stage_name} (ID: {self.stage_id})"
        """
Advanced Logging System
======================
Structured logging with different levels and handlers.
"""
import logging 
import json 
from logging.handlers import RotatingFileHandler, TimedRotatingFileHandler
from datetime import datetime
from typing import Dict,Any
import sys
class StructuredFormatter(logging.Formatter):
    """json structured log formatter."""
    def format(self, record:logging.LogRecord) -> str:
        log_object={
            "timestamp":datetime.utcnow().isoformat(),
            "level":record.levelname,
            "stage":getattr(record,"stage","unknow"),
            "stage_id":getattr(record,"stage_id","unknow"),
            "message":record.getMessage(),
            "module":record.module,
            "function":record.funcName,
            "line":record.lineno,
            "duration":getattr(record,"duration",None),
            "data_size":getattr(record,"data_size",None),
            "metadata":getattr(record,"metadata",{})
        }
        if record.exc_info:
            log_object["exception"]=self.formatException(record.exc_info)
            return json.dumps(log_object)
        class Piplinelogger:
            """centralized logging manager for the pipeline."""
            _instance=None
            def __new__(cls):
                if cls._instance is None:
                    cls._instance=super(Piplinelogger,cls).__new__(cls)
                    cls._instance._initialized=False
                return cls._instance
            self.logger=logging.getLogger("data_pipline")
            self.logger.setLevel(logging.info)
            console_handler=logging.StreamHandler(sys.stdout)
            console_formatter=logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
            console_handler.setFormatter(console_formatter)
            file_handler=RotatingFileHandler('logs\pipeline.log',maxBytes=10*1024*1024,backupCount=5)#10mb
            file_formatter=StructuredFormatter()
            error_handler=TimedRotatingFileHandler('logs\pipeline_error.log',when='midnight',backupCount=30)
            error_handler.setFormatter(file_formatter)
            self.logger.addHandler(console_handler)
            self.logger.addHandler(file_handler)
            self.logger.addHandler(error_handler)
            #log_stage_start
            def log_stage_start(self,stage:str,stage_id:str,**kwargs):
                extra={'stage':stage,'stage_id':stage_id,**kwargs}
                self.logger.info(f"Stage {stage} started.",extra=extra)
                def log_stage_end(self,stage:str,stage_id:str,duration:float,**kwargs):
                    extra={'stage':stage,'stage_id':stage_id,'duration':duration,**kwargs}
                    self.logger.info(f"Stage {stage} completed in {duration:.2f} seconds.",extra=extra)
                    def log_syage_warning(self,stage:str,stage_id:str,message:str,**kwargs):
                        extra={'stage':stage,'stage_id':stage_id,**kwargs}
                        self.logger.warning(message,extra=extra)
                        def log_stage_error(self,stage:str,stage_id:str,message:str,**kwargs):
                            extra={'stage':stage,'stage_id':stage_id,**kwargs}
                            self.logger.error(message,extra=extra)
                            def log_stage_error(self,stage:str,stage_id:str,message:str,**kwargs):
                                extra={'stage':stage,'stage_id':stage_id,**kwargs}
                                self.logger.error(message,extra=extra)
import time 
from dataclasses import dataclass,field
from typing import Dict,List,Optional
from datetime import datetime
import psutil
import pandas as pd 
@dataclass 
class StageMetrics:
    stage_name=str
    stage_id=str
    start_time:datetime
    end_time: Optional[datetime]=None
    duration: Optional[float]=None
    input_rows:Optional[int]=None
    output_rows:Optional[int]=None
    input_size:Optional[float]=None
    output_size:Optional[float]=None
    memory_usage_mb:Optional[float]=None
    cpu_usage_percent:Optional[float]=None
    success:bool=True
    error_message:open[str]=None
    def finalize(self):
        if self.end_time and self.start_time:
            import psutil
            process=psutil.Process()
            self.memory_usage_mb=process.memory_info().rss/1024/1024    
            self.cpu_usage_percent=process.cpu_percent(interval=None)
            from typing import List
            class MetricsCollector:
                def __init__(self):
                 self.stage_metrics:List[StageMetrics]= []
                 self.pipeline_start_time
                 self.pipeline_end_time
def start_pipeline(self):
 def start_stage(self,stage_name,stage_id,input_data=None):
    metrics=StageMetrics(
        stage_name=stage_name,
        stage_id=stage_id,
        start_time=datetime.now(),
    )
    if isinstance(input_data,pd.DataFrame):
        metrics.input_rows=len(input_data)
        metrics.input_size=input_data.memory_usage(deep=True).sum()/1024/1024
    self.stage_metrics.append(metrics)
def end_stage(self,stage_name,stage_id,success,output_data=None,error_message=None):
    for metrics in self.stage_metrics:
        if metrics.stage_id==stage_id:
            metrics.end_time=datetime.now()
            metrics.success=success
            metrics.error_message=error_message
            metrics.output_rows=len(output_data) 
            metrics.output_size=output_data.memory_usage(deep=True).sum()/1024/1024
            metrics.finalize()
            self.pipeline_end_time=datetime.now()
            records=[]
            for m in self.stage_metrics:
                records.append({
                    "stage_name":m.stage_name,
                    "stage_id":m.stage_id,
                    "start_time":m.start_time.isoformat(),
                    "end_time":m.end_time.isoformat() if m.end_time else None,
                    "duration_seconds":m.duration,
                    "input_rows":m.input_rows,
                    "output_rows":m.output_rows,
                    "input_size_mb":m.input_size,
                    "output_size_mb":m.output_size,
                    "memory_usage_mb":m.memory_usage_mb,
                    "cpu_usage_percent":m.cpu_usage_percent,
                    "success":m.success,
                    "error_message":m.error_message
                })
                df=pd.DataFrame(records)
                return df 
            from typing import Any, Optional, Dict
from threading import Lock
from datetime import datetime, timedelta
import hashlib
import pickle
import json


class CacheEntry:
    def init(self, key: str, value: Any, ttl: Optional[int] = None):
        self.key = key
        self.value = value
        self.created_at = datetime.now()
        self.ttl = ttl
        self.access_count = 0
        self.last_accessed = self.created_at

    def is_expired(self) -> bool:
        if self.ttl is None:
            return False
        return datetime.now() > self.created_at + timedelta(seconds=self.ttl)

    def access(self) -> Any:
        self.access_count += 1
        self.last_accessed = datetime.now()
        return self.value


class MemoryCache:
    def init(self, max_size: int = 1000, default_ttl: Optional[int] = 30):
        self.max_size = max_size
        self.default_ttl = default_ttl
        self.cache: Dict[str, CacheEntry] = {}
        self.lock = Lock()
        self.hits = 0
        self.misses = 0

    def generate_key(self, stage_name: str, data: Any) -> str:
        
        key_data = {
            'stage': stage_name,
            'data': data  
        }
        return hashlib.sha256(json.dumps(key_data, sort_keys=True).encode()).hexdigest()

    def get(self, stage_name: str, data: Any) -> Any:  # تأكد من وجود data 
        
        key = self.generate_key(stage_name, data)
        with self.lock:
            entry = self.key_data.get(key) 
            if entry and not entry.is_expired(): 
                self.hits += 1  
                return entry.access()
            else:
                self.misses += 1
                return None

    def set(self, stage_name: str, data: Any, result: Any, ttl: Optional[int] = None):
        key = self.generate_key(stage_name, data)
        with self.lock:
            self.key_data[key] = Entry(result, ttl or self.default_ttl)

class Entry:
    def __init__(self, value, ttl):
        self.value = value
    def is_expired(self):
        return False
    def access(self):
        self.access_count += 1
        return self.value
        self.last_accessed = datetime.now()
        return self.value
    def __init__(self,max_size:int=1000,default_ttl:Optional[int]=3600):
        self.max_size=max_size
        self.default_ttl=default_ttl
        self.key_data={}
        self.lock=Lock()
        self.hits=0
        self.misses=0
    def generate_key(self,stage_name:str,data:Any)->str:
        key_data={
            'stage':stage_name,
            'data_hash':hashlib.md5(str(data).encode()).hexdigest()
        }
        return hashlib.sha256(json.dumps(key_data,sort_keys=True).encode()).hexdigest()
    def get(self,stage_name:str,data:Any)->Optional[Any]:
        key=self.generate_key(stage_name,data)
        with self.lock:
            entry=self.key_data.get(key)
            if entry and not entry.is_expired():
                self.hits+=1
                return entry.access()
            else:
                self.misses+=1
                return None
    def set(self,stage_name:str,data:Any,result:Any,ttl:Optional[int]=None):
        if ttl is None:
            ttl=self.default_ttl
        expired_keys=[k for k,v in self.key_data.items() if v.is_expired()]
        if len(self.cache) >= self.max_size:
                lru_entry = min(self.cache.items(), key=lambda item: item[1].last_accessed)
                lru_key = lru_entry[0]
                self.cache.pop(lru_key, None)
    def set(self, stage_name: str, data: Any, result: Any, ttl: Optional[int] = None):
        key = self.generate_key(stage_name, data)
        if ttl is None:
            ttl = self.default_ttl
        self.cache[key] = CacheEntry(result, ttl)

    def clear(self):
        with self.lock:
            self.cache.clear()
            self.hits = 0
            self.misses = 0

    def get_stats(self):
        total = self.hits + self.misses
        hit_rate = self.hits / total if total > 0 else 0
        return {
            "size": len(self.cache),
            "hits": self.hits,
            "misses": self.misses,
            "hit_rate": hit_rate,
            "max_size": self.max_size
        }
    class DLQManger:
        def clear_records(self,record_ids:List[str]):
            self.records=[r for r in self.records if r.record_id not in record_ids]
            with open(self.dlq_file, 'w') as f:
             for record in self.records:
                f.write(json.dumps(record.to_dict()) + '\n')
    
    def export_to_csv(self, output_path: str):
        """Export DLQ records to CSV."""
        records_data = [r.to_dict() for r in self.records]
        df = pd.DataFrame(records_data)
        df.to_csv(output_path, index=False)
    
    def get_stats(self) -> Dict:
        """Get DLQ statistics."""
        if not self.records:
            return {"total_records": 0}
        
        by_stage = {}
        for record in self.records:
            by_stage[record.stage_name] = by_stage.get(record.stage_name, 0) + 1
        
        return {
            "total_records": len(self.records),
            "records_by_stage": by_stage,
            "max_retry_count": max(r.retry_count for r in self.records),
            "oldest_record": min(r.timestamp for r in self.records).isoformat(),
            "newest_record": max(r.timestamp for r in self.records).isoformat()
        }
    """
Secrets Manager
==============
Secure management of sensitive configuration.
"""

import os
import json
from typing import Dict, Any, Optional
from pathlib import Path
import base64
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.pbkdf2 import PBKDF2HMAC  
import dotenv


class SecretsManager:
    """Manage sensitive configuration securely."""
    
    def init(self, secrets_file: Optional[str] = None, key_file: Optional[str] = None):  
        dotenv.load_dotenv()
        
        self.secrets_file = Path(secrets_file or "configs/secrets.enc")
        self.key_file = Path(key_file or "configs/secret.key")
        self.secrets_file.parent.mkdir(exist_ok=True, parents=True)
        self._init_encryption()
    
    def _init_encryption(self):
        """Initialize encryption key."""
        if self.key_file.exists():
            with open(self.key_file, 'rb') as f:
                self.key = f.read()
        else:
            # Generate new key
            self.key = Fernet.generate_key()
            with open(self.key_file, 'wb') as f:
                f.write(self.key)
            os.chmod(self.key_file, 0o600)
        
        self.cipher = Fernet(self.key)
    
    def _derive_key_from_env(self) -> bytes:
        """Derive key from environment variable."""
        password = os.getenv("SECRETS_PASSWORD", "").encode()
        salt = b'data_pipeline_salt'
        
        kdf = PBKDF2HMAC(  
            algorithm=hashes.SHA256(),
            length=32,
            salt=salt,
            iterations=100000,
        )
        return base64.urlsafe_b64encode(kdf.derive(password))
    
    def save_secrets(self, secrets: Dict[str, Any]):
        """Encrypt and save secrets."""
        secrets_json = json.dumps(secrets).encode()
        encrypted = self.cipher.encrypt(secrets_json)
        
        with open(self.secrets_file, 'wb') as f:
            f.write(encrypted)
        os.chmod(self.secrets_file, 0o600)
    
    def load_secrets(self) -> Dict[str, Any]:
        """Load and decrypt secrets."""
        if not self.secrets_file.exists():
            return {}
        
        with open(self.secrets_file, 'rb') as f:
            encrypted = f.read()
        
        decrypted = self.cipher.decrypt(encrypted)
        return json.loads(decrypted.decode())
    
    def get_secret(self, key: str, default: Any = None) -> Any:
        """Get a specific secret."""
        env_value = os.getenv(key)
        if env_value is not None:
            return env_value
        
        secrets = self.load_secrets()
        return secrets.get(key, default)
    
    def update_secret(self, key: str, value: Any):
        """Update a specific secret."""
        secrets = self.load_secrets()
        secrets[key] = value
        self.save_secrets(secrets)
    
    def delete_secret(self, key: str):
        """Delete a secret."""
        secrets = self.load_secrets()
        if key in secrets:
            del secrets[key]
            self.save_secrets(secrets)
"""
Enhanced Pipeline Engine
========================
Main pipeline execution engine with all advanced features.
"""

from typing import List, Optional, Dict, Any
import time
from datetime import datetime
import pandas as pd
from pathlib import Path
import json
import traceback
from typing import List, Optional, Dict, Any

from pipeline.base import PipelineStage
from pipeline.monitoring.logger import PipelineLogger
from pipeline.monitoring.metrics import MetricsCollector
from pipeline.monitoring.tracer import DataTracer
from pipeline.cache.memory_cache import MemoryCache
from pipeline.retry.retry_wrapper import RetryStageWrapper
from pipeline.retry.dlq_manager import DLQManager, DLQRecord
from pipeline.exceptions import PipelineError

class DataPipeline:
    def init(self, stages: List[PipelineStage], name: str = "DataPipeline"):
        self.stages = stages
        self.name = name
        self.logger = PipelineLogger()
        self.metrics = MetricsCollector()
        self.tracer = DataTracer()
        self.cache = MemoryCache(max_size=100)
        self.dlq = DLQManager()
        self.execution_history = []
        self.current_stage = None

    def run(self, input_data: Any = None) -> Any:
        self.logger.log_pipeline_start(self.name)
        self.metrics.start_pipeline()
        self.tracer.start_trace()

        data = input_data
        context = {
            "pipeline_name": self.name,
            "start_time": datetime.now(),
            "current_stage_index": 0
        }
        
        try:
            for i, stage in enumerate(self.stages):
                self.current_stage = stage.stage_name
                context["current_stage_index"] = i
                context["stage_name"] = stage.stage_name
                context["stage_id"] = stage.stage_id
                
                cache_key = f"{stage.stage_name}_{i}"
                cached_result = self.cache.get(cache_key, data)
                
                if cached_result is not None:
                    self.logger.log_info(
                        f"Cache hit for stage {stage.stage_name}",
                        stage=stage.stage_name,
                        stage_id=stage.stage_id
                    )
                    data = cached_result
                    continue
                
                self.logger.log_stage_start(
                    stage.stage_name,
                    stage.stage_id,
                    stage_index=i,
                    total_stages=len(self.stages)
                )
                
                stage_metrics_id = self.metrics.start_stage(
                    stage.stage_name,
                    stage.stage_id,
                    data
                )
                
                try:
                    start_time = time.time()
                    
                    if hasattr(stage, 'set_context'):
                        stage.set_context(context)
                    
                    result = stage.process(data)
                    execution_time = time.time() - start_time
                    
                    self.cache.set(cache_key, data, result, ttl=300)
                    
                    self.metrics.end_stage(
                        stage_metrics_id,
                        result,
                        success=True
                    )
                    
                    self.logger.log_stage_end(
                        stage.stage_name,
                        stage.stage_id,
                        execution_time,
                        input_size=len(data) if isinstance(data, pd.DataFrame) else None,
                        output_size=len(result) if isinstance(result, pd.DataFrame) else None
                    )
                    
                    self.tracer.trace_stage(
                        stage.stage_name,
                        stage.stage_id,
                        data,
                        result
                    )
                    
                    data = result
                    
                except Exception as e:
                    execution_time = time.time() - start_time
                    
                    self.logger.log_error(
                        stage.stage_name,
                        stage.stage_id,
                        "Stage execution failed",
                        exception=e
                    )
                    
                    self.metrics.end_stage(
                        stage_metrics_id,
                        None,
                        success=False,
                        error_message=str(e)
                    )
                    
                    dlq_record = DLQRecord(
                        stage_name=stage.stage_name,
                        data=data,
                        error=str(e),
                        metadata={
                            "stage_index": i,
                            "execution_time": execution_time,
                            "pipeline_name": self.name
                        }
                    )
                    self.dlq.add_record(dlq_record)
                    
                    if self._should_continue_on_error(stage, e):
                        self.logger.log_warning(
                            stage.stage_name,
                            stage.stage_id,
                            f"Continuing pipeline despite error: {e}"
                        )
                        continue
                    else:
                        raise StageExecutionError(
                            f"Stage {stage.stage_name} failed",
                            stage_name=stage.stage_name,
                            stage_index=i
                        ) from e
            
            self.metrics.end_pipeline()
            self.tracer.end_trace()
            
            summary = self.metrics.get_summary()
            self.logger.log_pipeline_end(
                self.name,
                summary["total_duration_seconds"],
                summary
            )
            
            self._generate_execution_report()
            
            return data
            
        except Exception as e:
            self.logger.log_error(
                "Pipeline",
                "main",
                f"Pipeline execution failed: {e}",
                exception=e
            )
            
            self._generate_error_report(e)
            
            raise PipelineError(f"Pipeline {self.name} failed") from e
    
    def _should_continue_on_error(self, stage: PipelineStage, error: Exception) -> bool:
        if hasattr(stage, 'continue_on_error'):
            return stage.continue_on_error
        return False
    
    def _generate_execution_report(self):
        report = {
    "pipeline_name": self.name,     
    "execution_time": datetime.now().isoformat(),
    "metrics_summary": self.metrics.get_summary(),
    "cache_stats": self.cache.get_stats(),
    "dlq_stats": self.dlq.get_stats(),
    "stages_executed": [
        {                                
            "name": stage.stage_name,
            "id": stage.stage_id,
            "type": stage.__class__.__name__   
        }
        for stage in self.stages
    ]
}
        
        report_file = f"reports/{self.name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        Path("reports").mkdir(exist_ok=True)
        
        with open(report_file, 'w') as f:
            json.dump(report, f, indent=2)
        
        self.logger.log_info(
            "Pipeline",
            "main",
            f"Execution report saved to {report_file}"
        )
    
    def _generate_error_report(self, error: Exception):
        error_report = {
    "pipeline_name": self.name,          
    "error_time": datetime.now().isoformat(),
    "error_type": type(error).__name__,  
    "error_message": str(error),
    "current_stage": self.current_stage,
    "metrics_at_failure": self.metrics.get_summary(),
    "traceback": self._get_traceback(error)
}
        
        error_file = f"reports/errors/{self.name}_error_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        Path("reports/errors").mkdir(exist_ok=True)
        
        with open(error_file, 'w') as f:
            json.dump(error_report, f, indent=2)
    
    def _get_traceback(self, error: Exception) -> str:
        return ''.join(traceback.format_exception(type(error), error, error.traceback))
    
    def get_execution_history(self) -> pd.DataFrame:
        return pd.DataFrame(self.execution_history)
    
    def add_stage(self, stage: PipelineStage, position: Optional[int] = None):
        if position is None:
            self.stages.append(stage)
        else:
            self.stages.insert(position, stage)
    
    def remove_stage(self, stage_name: str):
        self.stages = [s for s in self.stages if s.stage_name != stage_name]
        """
Schema Validator with Pandera
=============================
Advanced data validation using schema definitions.
"""

import pandera as pa
from pandera import DataFrameSchema, Column, Check
from typing import Dict, Any, Optional
import pandas as pd

from ..base import PipelineStage
from ..monitoring.logger import PipelineLogger


class SchemaValidator(PipelineStage):
    """Validate data against a predefined schema using Pandera."""
    
    def init(self, schema_config: Dict[str, Any], name: str = "SchemaValidator"):
        super().init(name)
        self.schema_config = schema_config
        self.logger = PipelineLogger()
        self.schema = self._build_schema()
        
    def _build_schema(self) -> DataFrameSchema:
        """Build Pandera schema from configuration."""
        schema_builder = DataFrameSchema()
        
        for column_config in self.schema_config.get("columns", []):
            column_name = column_config["name"]
            try:
                column_type = getattr(pa, column_config["type"])
            except AttributeError:
                raise ValueError(f"Invalid column type: {column_config['type']}")
            column = Column(
                column_type,
                nullable=column_config.get("nullable", False),
                unique=column_config.get("unique", False),
                coerce=column_config.get("coerce", False)
            )
            checks = []
            for check_config in column_config.get("checks", []):
                check_type = check_config["type"]
                check_args = check_config.get("args", {})
                
                if check_type == "greater_than":
                    checks.append(Check.greater_than(**check_args))
                elif check_type == "less_than":
                    checks.append(Check.less_than(**check_args))
                elif check_type == "in_range":
                    checks.append(Check.in_range(**check_args))
                    checks.append(Check.isin(**check_args))
                elif check_type == "str_length":
                     checks.append(Check.str_length(**check_args))
                elif check_type == "regex":
                    checks.append(Check.str_matches(**check_args))
            
            if checks:
                column = column.add_checks(checks)
            
            schema_builder = schema_builder.add_column(column_name, column)
        
        return schema_builder
    
    def process(self, df: pd.DataFrame) -> pd.DataFrame:
        """Validate DataFrame against schema."""
        self.logger.log_info(
            self.stage_name,
            self.stage_id,
            f"Validating DataFrame with {len(self.schema.columns)} columns"
        )
        
        try:
            # Validate schema
            validated_df = self.schema.validate(df, lazy=True)
            
            self.logger.log_info(
                self.stage_name,
                self.stage_id,
                f"Schema validation passed: {len(validated_df)} rows"
            )
            
            return validated_df
            
        except pa.errors.SchemaErrors as e:
            self.logger.log_error(
                self.stage_name,
                self.stage_id,
                f"Schema validation failed with {len(e.failure_cases)} errors",
                exception=e
            )
            
            # Log detailed errors
            error_summary = e.failure_cases.groupby(["column", "check"]).size().to_dict()
            self.logger.log_data_info(
                self.stage_name,
                self.stage_id,
                {"validation_errors": error_summary}
            )
            
            # Option to fix or raise
            if self.schema_config.get("fix_errors", False):
                self.logger.log_warning(
                    self.stage_name,
                    self.stage_id,
                    "Attempting to fix validation errors"
                )
                return self._fix_validation_errors(df, e.failure_cases)
            else:
                raise
    
    def _fix_validation_errors(self, df: pd.DataFrame, failure_cases: pd.DataFrame) -> pd.DataFrame:
        """Attempt to fix validation errors."""
        fixed_df = df.copy()
        
        for _, failure in failure_cases.iterrows():
            column = failure["column"]
            check = failure["check"]
            index = failure["index"]
            
            if check == "nullable":
                # Handle null values
                if self.schema_config.get("fillna_strategy") == "mean":
                    if column in fixed_df.columns and pd.api.types.is_numeric_dtype(fixed_df[column]):
                        fixed_df.loc[index, column] = fixed_df[column].mean()
                elif self.schema_config.get("fillna_strategy") == "median":
                    if column in fixed_df.columns and pd.api.types.is_numeric_dtype(fixed_df[column]):
                        fixed_df.loc[index, column] = fixed_df[column].median()
                else:
                    fixed_df = fixed_df.dropna(subset=[column])
        
        self.logger.log_info(
            self.stage_name,
            self.stage_id,
            f"Fixed {len(failure_cases)} validation errors"
        )
        
        return fixed_df
    # ---------- base.py ----------
class PipelineStage:
    def init(self, name):
        self.stage_name = name
        self.stage_id = id(self)
    
    def process(self, data):
        return data


# ---------- exceptions.py ----------
class PipelineError(Exception):
    pass

class StageExecutionError(Exception):
    def init(self, message, stage_name, stage_index):
        super().init(message)
        self.stage_name = stage_name
        self.stage_index = stage_index


# ---------- monitoring/logger.py ----------
class PipelineLogger:
    def log_info(self, stage_name, stage_id, message):
        print(f"[INFO] {stage_name}: {message}")
    
    def log_error(self, stage_name, stage_id, message, exception=None):
        print(f"[ERROR] {stage_name}: {message}")
        if exception:
            print(f"Exception: {exception}")
    
    def log_warning(self, stage_name, stage_id, message):
        print(f"[WARNING] {stage_name}: {message}")
    
    def log_data_info(self, stage_name, stage_id, data):
        print(f"[DATA] {stage_name}: {data}")
    
    def log_pipeline_start(self, name):
        print(f"[PIPELINE] Starting {name}")
    
    def log_pipeline_end(self, name, duration, summary):
        print(f"[PIPELINE] {name} completed in {duration}s")
    
    def log_stage_start(self, stage_name, stage_id, stage_index, total_stages):
        print(f"[STAGE] Starting {stage_name} ({stage_index+1}/{total_stages})")
    
    def log_stage_end(self, stage_name, stage_id, duration, input_size=None, output_size=None):
        print(f"[STAGE] {stage_name} completed in {duration}s")


# ---------- Schema JSON ----------
schema_json = {
    "columns": [
        {
            "name": "product_id",
            "type": "Int64",
            "nullable": False,
            "checks": [
                {"type": "greater_than", "args": {"min_value": 0}}
            ]
        },
        {
            "name": "region",
            "type": "String",
            "nullable": False,
            "checks": [
                {"type": "isin", "args": {"values": ["North", "South", "East", "West"]}}
            ]
        },
        {
            "name": "quantity",
            "type": "Int64",
            "nullable": False,
            "checks": [
                {"type": "greater_than", "args": {"min_value": 1}}
            ]
        },
        {
            "name": "price",
            "type": "Float64",
            "nullable": False,
            "checks": [
                {"type": "greater_than", "args": {"min_value": 0}}
            ]
        },
        {
            "name": "cost",
            "type": "Float64",
            "nullable": True,
            "checks": [
                {"type": "greater_than", "args": {"min_value": 0}}
            ]
        },
        {
            "name": "date",
            "type": "DateTime",
            "nullable": False
        }
    ]
}
