#!/usr/bin/env python3
"""
Deployment Script for Data Pipeline
"""

import argparse
import yaml
import subprocess
import sys
from pathlib import Path


def deploy_pipeline(environment: str, config_path: str):
    """Deploy pipeline to specified environment."""
    
    environments = {
        "development": {
            "docker_compose": "docker-compose.dev.yml",
            "config": "configs/dev/",
            "secrets": ".env.dev"
        },
        "staging": {
            "docker_compose": "docker-compose.staging.yml",
            "config": "configs/staging/",
            "secrets": ".env.staging"
        },
        "production": {
            "docker_compose": "docker-compose.prod.yml",
            "config": "configs/production/",
            "secrets": ".env.production"
        }
    }
    
    if environment not in environments:
        print(f"Error: Unknown environment {environment}")
        sys.exit(1)
    
    env_config = environments[environment]
    
    print(f"Deploying to {environment} environment...")
    
    # Load deployment configuration
    with open("deployment.yaml", 'r') as f:
        deployment_config = yaml.safe_load(f)
    
    # Build Docker image
    print("Building Docker image...")
    subprocess.run([
        "docker", "build",
        "-t", f"data-pipeline:{environment}",
        "--build-arg", f"ENVIRONMENT={environment}",
        "."
    ], check=True)
    
    # Deploy using Docker Compose
    print(f"Starting services with {env_config['docker_compose']}...")
    subprocess.run([
        "docker-compose",
        "-f", env_config['docker_compose'],
        "up", "-d"
    ], check=True)
    
    print(f"✅ Deployment to {environment} completed successfully!")


if __name__== "main":
    parser = argparse.ArgumentParser(description="Deploy Data Pipeline")
    parser.add_argument(
        "environment",
        choices=["development", "staging", "production"],
        help="Deployment environment"
    )
    parser.add_argument(
        "--config",
        default="deployment.yaml",
        help="Deployment configuration file"
    )
    
    args = parser.parse_args()
    deploy_pipeline(args.environment, args.config)