"""
Configuration loader for the Ray Remote Task Execution workflow.

Reads YAML configuration files and provides typed access to settings.
"""

import logging
from pathlib import Path
from typing import Any, Dict, Optional

import yaml

logger = logging.getLogger(__name__)

DEFAULT_CONFIG_PATH = Path(__file__).parent / "default.yaml"


def load_config(config_path: Optional[str] = None) -> Dict[str, Any]:
    """Load workflow configuration from a YAML file.

    Args:
        config_path: Path to YAML config file. If None, uses default.yaml.

    Returns:
        Configuration dictionary.
    """
    path = Path(config_path) if config_path else DEFAULT_CONFIG_PATH

    if not path.exists():
        logger.warning("Config file not found at %s, using empty config.", path)
        return {}

    with open(path, "r") as f:
        config = yaml.safe_load(f) or {}

    logger.info("Loaded configuration from %s", path)
    return config


def get_runtime_config(config: Dict[str, Any]) -> Dict[str, Any]:
    """Extract runtime initialization parameters from config.

    Args:
        config: Full configuration dictionary.

    Returns:
        Kwargs suitable for RuntimeManager.init().
    """
    runtime_cfg = config.get("runtime", {})
    kwargs: Dict[str, Any] = {}

    if runtime_cfg.get("address") is not None:
        kwargs["address"] = runtime_cfg["address"]
    if runtime_cfg.get("num_cpus") is not None:
        kwargs["num_cpus"] = runtime_cfg["num_cpus"]
    if runtime_cfg.get("num_gpus") is not None:
        kwargs["num_gpus"] = runtime_cfg["num_gpus"]
    if runtime_cfg.get("runtime_env") is not None:
        kwargs["runtime_env"] = runtime_cfg["runtime_env"]

    return kwargs


def get_task_config(config: Dict[str, Any]) -> Dict[str, Any]:
    """Extract task configuration parameters.

    Args:
        config: Full configuration dictionary.

    Returns:
        Task configuration dictionary.
    """
    return config.get("tasks", {})


def get_logging_level(config: Dict[str, Any]) -> int:
    """Extract logging level from config.

    Args:
        config: Full configuration dictionary.

    Returns:
        Python logging level integer.
    """
    level_name = config.get("logging", {}).get("level", "INFO")
    return getattr(logging, level_name.upper(), logging.INFO)
