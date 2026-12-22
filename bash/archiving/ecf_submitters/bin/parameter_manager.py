"""
ECF Submitter - Parameter Manager Module

Handles parameter validation, conversion, formatting, and batching.

This module provides:
- Parameter normalization (comma, slash, list formats)
- Validation with range checking
- Batch calculation for parallel processing
- Archival parameter mapping
- Parameter comparison (ignores format differences)
"""

from typing import List, Dict, Union, Tuple
import re


class ParameterManager:
    """Manage, normalize, and validate ECF submission parameters."""
    
    # Known parameter ranges (can be expanded)
    PARAM_RANGES = {
        'an': {
            'sfc': (1, 350000),    # Analysis surface parameters
            'ml': (1, 350000),     # Analysis model level parameters
            'hl': (1, 350000),     # Analysis hybrid level parameters
            'pl': (1, 350000),     # Analysis pressure level parameters
        },
        'fc': {
            'sfc': (1, 350000),    # Forecast surface parameters
            'acc': (1, 350000),    # Forecast accumulated parameters
            'ml': (1, 350000),     # Forecast model level parameters
            'pl': (1, 350000),     # Forecast pressure level parameters
        }
    }
    
    def __init__(self):
        """Initialize ParameterManager."""
        self.validation_enabled = True
    
    def normalize_params(self, params: Union[str, List[int]]) -> str:
        """
        Normalize parameters to slash-separated string format.
        
        Handles multiple input formats:
        - "31,34,78" (comma-separated) → "31/34/78"
        - "31/34/78" (slash-separated) → "31/34/78"
        - [31, 34, 78] (list) → "31/34/78"
        
        Args:
            params: Parameters in any supported format
            
        Returns:
            Normalized slash-separated string
        """
        if isinstance(params, list):
            # Convert list to slash format
            return '/'.join(str(p) for p in params)
        
        # Convert to string if needed
        params_str = str(params).strip()
        
        # Replace commas with slashes
        params_str = params_str.replace(',', '/')
        
        # Remove spaces
        params_str = params_str.replace(' ', '')
        
        return params_str
    
    def parse_params(self, params: Union[str, List[int]]) -> List[int]:
        """
        Parse parameters to list of integers.
        
        Args:
            params: Parameters in any supported format
            
        Returns:
            List of integer parameter values
            
        Raises:
            ValueError: If parameters cannot be parsed
        """
        if isinstance(params, list):
            return [int(p) for p in params]
        
        params_str = str(params).strip()
        
        # Handle both comma and slash separation
        params_str = params_str.replace(',', '/').replace(' ', '')
        
        try:
            return [int(p) for p in params_str.split('/')]
        except ValueError as e:
            raise ValueError(f"Cannot parse parameters '{params}': {e}")
    
    def validate_params(
        self, 
        params: Union[str, List[int]], 
        param_type: str = 'an',
        level_type: str = 'sfc'
    ) -> bool:
        """
        Validate parameter values against known ranges.
        
        Args:
            params: Parameters to validate
            param_type: Parameter type ('an' or 'fc')
            level_type: Level type ('sfc', 'ml', 'hl', 'pl', 'acc')
            
        Returns:
            True if valid
            
        Raises:
            ValueError: If parameters invalid
        """
        if not self.validation_enabled:
            return True
        
        param_list = self.parse_params(params)
        
        if param_type not in self.PARAM_RANGES:
            raise ValueError(f"Unknown parameter type: {param_type}")
        
        if level_type not in self.PARAM_RANGES[param_type]:
            raise ValueError(f"Unknown level type for {param_type}: {level_type}")
        
        min_val, max_val = self.PARAM_RANGES[param_type][level_type]
        
        for param in param_list:
            if param < min_val or param > max_val:
                raise ValueError(
                    f"Parameter {param} out of range [{min_val}, {max_val}] "
                    f"for {param_type}/{level_type}"
                )
        
        return True
    
    def compare_params(
        self,
        params1: Union[str, List[int]],
        params2: Union[str, List[int]]
    ) -> bool:
        """
        Compare two parameter sets, ignoring format differences.
        
        Args:
            params1: First parameter set
            params2: Second parameter set
            
        Returns:
            True if parameters are equivalent
        """
        list1 = sorted(self.parse_params(params1))
        list2 = sorted(self.parse_params(params2))
        
        return list1 == list2
    
    def split_params_into_batches(
        self,
        params: Union[str, List[int]],
        num_batches: int
    ) -> List[str]:
        """
        Split parameters into batches for parallel processing.
        
        Distributes parameters as evenly as possible.
        If uneven division, first batches get extra parameters.
        
        Args:
            params: Parameters to split
            num_batches: Number of batches to create
            
        Returns:
            List of normalized parameter strings (one per batch)
            
        Raises:
            ValueError: If num_batches <= 0
        """
        if num_batches <= 0:
            raise ValueError("num_batches must be positive")
        
        param_list = self.parse_params(params)
        
        if num_batches >= len(param_list):
            # More batches than parameters
            return [self.normalize_params([p]) for p in param_list]
        
        # Calculate batch sizes
        base_size = len(param_list) // num_batches
        remainder = len(param_list) % num_batches
        
        batches = []
        idx = 0
        
        for batch_num in range(num_batches):
            # First 'remainder' batches get one extra parameter
            batch_size = base_size + (1 if batch_num < remainder else 0)
            batch_params = param_list[idx:idx + batch_size]
            batches.append(self.normalize_params(batch_params))
            idx += batch_size
        
        return batches
    
    def apply_archival_overrides(
        self,
        params: Union[str, List[int]],
        overrides: Dict[str, str]
    ) -> str:
        """
        Apply archival parameter overrides.
        
        Some parameters map to different values in archival.
        This function replaces original parameters with their archival equivalents.
        
        Args:
            params: Original parameters
            overrides: Dictionary mapping original → archival parameter IDs
                      (e.g., {"173": "235244", "260649": "263006"})
            
        Returns:
            Normalized string with overrides applied
        """
        param_list = self.parse_params(params)
        
        # Apply overrides
        result = []
        for param in param_list:
            param_str = str(param)
            if param_str in overrides:
                result.append(int(overrides[param_str]))
            else:
                result.append(param)
        
        return self.normalize_params(result)
    
    def get_param_description(self, param_id: Union[int, str]) -> str:
        """
        Get human-readable description of a parameter (if available).
        
        Args:
            param_id: Parameter ID
            
        Returns:
            Description string or parameter ID if not found
        """
        # This could be extended with actual parameter metadata
        param_descriptions = {
            '31': 'Geopotential',
            '34': 'Sea ice cover',
            '78': 'Soil wetness',
            '79': 'Soil temperature',
            '131': 'U component wind',
            '132': 'V component wind',
            '139': 'Soil moisture',
            '141': 'Net downward short-wave radiation flux',
            '143': 'Net downward long-wave radiation flux',
        }
        
        return param_descriptions.get(str(param_id), f"Parameter {param_id}")
    
    def disable_validation(self) -> None:
        """Disable parameter validation (for testing)."""
        self.validation_enabled = False
    
    def enable_validation(self) -> None:
        """Enable parameter validation."""
        self.validation_enabled = True
