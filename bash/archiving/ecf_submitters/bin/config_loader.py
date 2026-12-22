"""
ECF Submitter - Config Loader Module

Loads and manages YAML-based configuration for ECF suite submission.

This module provides:
- Load job_selections.yaml configuration
- Resolve inheritance (inherits_from)
- Validation of required sections
- Typed access to configuration sections
"""

import yaml
from pathlib import Path
from typing import Dict, Any, List, Optional


class ConfigLoader:
    """Load and manage YAML configuration for ECF suite submission."""
    
    # Configuration file locations (try multiple paths)
    CONFIG_PATHS = [
        Path(__file__).parent / 'job_selections.yaml',  # bin/job_selections.yaml
        Path(__file__).parent.parent / 'config' / 'job_selections.yaml',  # config/job_selections.yaml
        Path(__file__).parent.parent.parent / 'config' / 'job_selections.yaml',
        Path('job_selections.yaml'),  # Current directory
        Path('config/job_selections.yaml'),  # Relative config dir
        Path('../config/job_selections.yaml'),  # Relative to parent
    ]
    
    def __init__(self, config_file: Optional[Path] = None):
        """
        Initialize ConfigLoader.
        
        Args:
            config_file: Path to YAML configuration file (tries default paths)
        """
        self.config_file = None
        self.config: Dict[str, Any] = {}
        
        if config_file:
            self.config_file = Path(config_file)
        else:
            # Try to find config file
            for path in self.CONFIG_PATHS:
                if path.exists():
                    self.config_file = path
                    break
        
        self._load_config()
    
    def _load_config(self) -> None:
        """Load configuration from YAML file."""
        if self.config_file is None or not self.config_file.exists():
            raise FileNotFoundError(
                f"Configuration file not found. Tried: {self.CONFIG_PATHS}"
            )
        
        with open(self.config_file, 'r') as f:
            self.config = yaml.safe_load(f) or {}
    
    def _resolve_inheritance(self, section: Dict[str, Any], section_name: str) -> Dict[str, Any]:
        """
        Resolve inheritance for a configuration section.
        
        Args:
            section: The section to resolve
            section_name: Name of the section (for error messages)
            
        Returns:
            Resolved configuration dictionary with inheritance applied
        """
        if 'inherits_from' not in section:
            return section.copy()
        
        parent_name = section['inherits_from']
        parent_section = self.config.get(section_name, {}).get(parent_name)
        
        if parent_section is None:
            raise ValueError(f"Parent section '{parent_name}' not found for {section_name}")
        
        # Recursively resolve parent inheritance
        resolved_parent = self._resolve_inheritance(parent_section, section_name)
        
        # Merge: start with parent, override with child
        merged = self._deep_merge(resolved_parent, section)
        
        return merged
    
    def _deep_merge(self, parent: Dict[str, Any], child: Dict[str, Any]) -> Dict[str, Any]:
        """Deep merge child into parent (child overrides parent)."""
        merged = parent.copy()
        
        for key, value in child.items():
            if key == 'inherits_from':
                continue  # Skip the inheritance directive itself
            
            if key in merged and isinstance(merged[key], dict) and isinstance(value, dict):
                # Recursively merge dicts
                merged[key] = self._deep_merge(merged[key], value)
            else:
                # Override with child value
                merged[key] = value
        
        return merged
    
    def validate(self) -> bool:
        """
        Validate that configuration has required sections.
        
        Returns:
            True if valid
            
        Raises:
            ValueError: If configuration is invalid
        """
        required_sections = ['processing_types', 'parameter_sets']
        
        for section in required_sections:
            if section not in self.config:
                raise ValueError(f"Missing required configuration section: {section}")
        
        return True
    
    def get_processing_types(self) -> Dict[str, Any]:
        """
        Get available processing types.
        
        Returns:
            Dictionary of processing type definitions
        """
        return self.config.get('processing_types', {})
    
    def get_parameter_set(self, name: str) -> Dict[str, Any]:
        """
        Get parameter set by name, with inheritance resolved.
        
        Args:
            name: Name of the parameter set
            
        Returns:
            Parameter set dictionary with inheritance resolved
            
        Raises:
            ValueError: If parameter set not found
        """
        parameter_sets = self.config.get('parameter_sets', {})
        
        if name not in parameter_sets:
            raise ValueError(
                f"Parameter set '{name}' not found. Available: {list(parameter_sets.keys())}"
            )
        
        param_set = parameter_sets[name]
        return self._resolve_inheritance(param_set, 'parameter_sets')
    
    def get_job_definition(self, name: str) -> Dict[str, Any]:
        """
        Get job definition by name, with inheritance resolved.
        
        Args:
            name: Name of the job definition
            
        Returns:
            Job definition dictionary with inheritance resolved
            
        Raises:
            ValueError: If job definition not found
        """
        job_defs = self.config.get('job_definitions', {})
        
        if name not in job_defs:
            raise ValueError(
                f"Job definition '{name}' not found. Available: {list(job_defs.keys())}"
            )
        
        job_def = job_defs[name]
        return self._resolve_inheritance(job_def, 'job_definitions')
    
    def list_parameter_sets(self) -> List[str]:
        """
        List all available parameter sets.
        
        Returns:
            List of parameter set names
        """
        return list(self.config.get('parameter_sets', {}).keys())
    
    def list_job_definitions(self) -> List[str]:
        """
        List all available job definitions.
        
        Returns:
            List of job definition names
        """
        return list(self.config.get('job_definitions', {}).keys())
    
    def list_processing_types(self) -> List[str]:
        """
        List all available processing types.
        
        Returns:
            List of processing type names
        """
        return list(self.get_processing_types().keys())
