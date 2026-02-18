"""
Integration Tests for Complete Pipeline
"""

import unittest
import pandas as pd
import tempfile
import json
import shutil
from pathlib import Path

from pipeline.engine import DataPipeline
from pipeline.factory import StageFactory
from pipeline.config.config_manager import ConfigManager

class TestPipelineIntegration(unittest.TestCase):

    def setUp(self):  
        # Create temporary directory  
        self.test_dir = tempfile.mkdtemp()  
          
        # Create test data  
        self.test_data = pd.DataFrame({  
            'date': pd.date_range('2024-01-01', periods=100),  
            'product_id': [f'PROD_{i%10}' for i in range(100)],  
            'quantity': [i for i in range(100)],  
            'price': [10.0 + i*0.1 for i in range(100)],  
            'cost': [5.0 + i*0.05 for i in range(100)],  
            'region': ['North', 'South', 'East', 'West'] * 25  
        })  
          
        # Save test data  
        self.data_path = Path(self.test_dir) / 'test_sales.csv'  
        self.test_data.to_csv(self.data_path, index=False)  
          
        # Create test config  
        self.config = {  
            "pipeline": {  
                "name": "TestPipeline",  
                "settings": {  
                    "enable_caching": False,  
                    "enable_monitoring": False  
                },  
                "stages": [  
                    {  
                        "type": "csv_source",  
                        "name": "TestLoader",  
                        "config": {  
                            "path": str(self.data_path)  
                        }  
                    },  
                    {  
                        "type": "transformer",  
                        "name": "TestTransformer",  
                        "config": {  
                            "strategies": [  
                                {  
                                    "type": "feature_engineering",  
                                    "config": {  
                                        "new_columns": [  
                                            {  
                                                "name": "total_sale",  
                                                "expression": "quantity * price"  
                                            }  
                                        ]  
                                    }  
                                }  
                            ]  
                        }  
                    },  
                    {  
                        "type": "aggregator",  
                        "name": "TestAggregator",  
                        "config": {  
                            "group_by": ["product_id"],  
                            "aggregations": {  
                                "total_sale": "sum",  
                                "quantity": "sum"  
                            }  
                        }  
                    }  
                ]  
            }  
        }  
          
        # Save config  
        self.config_path = Path(self.test_dir) / 'test_config.json'  
        with open(self.config_path, 'w') as f:  
            json.dump(self.config, f)  
    
    def test_complete_pipeline_execution(self):  
        """Test complete pipeline execution."""  
        config_manager = ConfigManager(str(self.config_path))  
        pipeline_config = config_manager.load_config()  
          
        # Build pipeline  
        stages = []  
        for stage_config in pipeline_config['pipeline']['stages']:  
            stage = StageFactory.create(stage_config)  
            stages.append(stage)  
          
        pipeline = DataPipeline(stages, name="TestPipeline")  
          
        # Execute pipeline
        result = pipeline.run()  
          
        # Assertions  
        self.assertIsInstance(result, pd.DataFrame)  
        self.assertGreater(len(result), 0)  
        self.assertIn('total_sale', result.columns)  
        self.assertIn('product_id', result.columns)  
          
        # Verify aggregation  
        self.assertEqual(len(result['product_id'].unique()), 10)  
    
    def test_pipeline_with_errors(self):  
        """Test pipeline error handling."""  
        # Create config with invalid stage  
        error_config = self.config.copy()  
        error_config['pipeline']['stages'].append({  
            "type": "invalid_stage",  
            "name": "InvalidStage"  
        })  
        
        # Save error config to temporary file  
        error_config_path = Path(self.test_dir) / 'error_config.json'  
        with open(error_config_path, 'w') as f:  
            json.dump(error_config, f)  
        
        # Test that StageFactory raises exception for invalid stage type  
        with self.assertRaises(Exception) as context:  
            config_manager = ConfigManager(str(error_config_path))  
            pipeline_config = config_manager.load_config()  
              
            stages = []  
            for stage_config in pipeline_config['pipeline']['stages']:  
                stage = StageFactory.create(stage_config)  
                stages.append(stage)  
              
            pipeline = DataPipeline(stages)  
            pipeline.run()  
        
        # Optional: Verify the exception message  
        self.assertIn('invalid_stage', str(context.exception))  
    
    def tearDown(self):  
        # Cleanup  
        shutil.rmtree(self.test_dir)
if __name__ == '__main__':
    unittest.main()