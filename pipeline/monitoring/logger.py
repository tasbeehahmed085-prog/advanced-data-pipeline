class PipelineLogger:
    def log_info(self, stage_name, stage_id, message):
        print(f"[INFO] {stage_name}: {message}")
    
    def log_error(self, stage_name, stage_id, message, exception=None):
        print(f"[ERROR] {stage_name}: {message}")
        if exception:
            print(f"Exception: {exception}")
    
    def log_warning(self, stage_name, stage_id, message):
        print(f"[WARNING] {stage_name}: {message}")