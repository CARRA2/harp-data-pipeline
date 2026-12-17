"""
Test suite for parameter_manager module

Tests parameter normalization, validation, batching, and comparison.
"""

import pytest
from parameter_manager import ParameterManager


class TestParameterNormalization:
    """Test parameter normalization."""
    
    @pytest.fixture
    def pm(self):
        """Create a ParameterManager instance."""
        return ParameterManager()
    
    def test_normalize_comma_separated(self, pm):
        """Test normalization of comma-separated parameters."""
        result = pm.normalize_params("31,34,78")
        assert result == "31/34/78"
    
    def test_normalize_slash_separated(self, pm):
        """Test that slash-separated parameters pass through."""
        result = pm.normalize_params("31/34/78")
        assert result == "31/34/78"
    
    def test_normalize_list_input(self, pm):
        """Test normalization of list input."""
        result = pm.normalize_params([31, 34, 78])
        assert result == "31/34/78"
    
    def test_normalize_handles_spaces(self, pm):
        """Test that spaces are removed."""
        result = pm.normalize_params("31, 34, 78")
        assert result == "31/34/78"
    
    def test_normalize_handles_mixed_separators(self, pm):
        """Test handling of mixed separators."""
        result = pm.normalize_params("31,34/78")
        assert result == "31/34/78"


class TestParameterParsing:
    """Test parameter parsing to lists."""
    
    @pytest.fixture
    def pm(self):
        return ParameterManager()
    
    def test_parse_comma_separated(self, pm):
        """Test parsing comma-separated parameters."""
        result = pm.parse_params("31,34,78")
        assert result == [31, 34, 78]
    
    def test_parse_slash_separated(self, pm):
        """Test parsing slash-separated parameters."""
        result = pm.parse_params("31/34/78")
        assert result == [31, 34, 78]
    
    def test_parse_list_input(self, pm):
        """Test parsing list input."""
        result = pm.parse_params([31, 34, 78])
        assert result == [31, 34, 78]
    
    def test_parse_single_parameter(self, pm):
        """Test parsing single parameter."""
        result = pm.parse_params("31")
        assert result == [31]
    
    def test_parse_invalid_raises_error(self, pm):
        """Test that invalid parameters raise ValueError."""
        with pytest.raises(ValueError):
            pm.parse_params("31,abc,78")


class TestParameterValidation:
    """Test parameter validation."""
    
    @pytest.fixture
    def pm(self):
        pm = ParameterManager()
        pm.enable_validation()
        return pm
    
    def test_valid_analysis_sfc_parameters(self, pm):
        """Test that valid analysis/sfc parameters pass."""
        assert pm.validate_params([31, 34, 78], 'an', 'sfc') is True
    
    def test_invalid_parameter_type_raises(self, pm):
        """Test that invalid parameter type raises."""
        with pytest.raises(ValueError):
            pm.validate_params([31], 'invalid', 'sfc')
    
    def test_invalid_level_type_raises(self, pm):
        """Test that invalid level type raises."""
        with pytest.raises(ValueError):
            pm.validate_params([31], 'an', 'invalid')
    
    def test_validation_can_be_disabled(self, pm):
        """Test that validation can be disabled."""
        pm.disable_validation()
        # Should not raise even with invalid parameters
        assert pm.validate_params([9999999], 'invalid', 'type') is True
        pm.enable_validation()


class TestParameterComparison:
    """Test parameter comparison."""
    
    @pytest.fixture
    def pm(self):
        return ParameterManager()
    
    def test_compare_same_format(self, pm):
        """Test comparing parameters in same format."""
        assert pm.compare_params("31,34,78", "31,34,78") is True
    
    def test_compare_different_formats(self, pm):
        """Test comparing parameters in different formats."""
        assert pm.compare_params("31,34,78", "31/34/78") is True
    
    def test_compare_list_and_string(self, pm):
        """Test comparing list and string parameters."""
        assert pm.compare_params([31, 34, 78], "31,34,78") is True
    
    def test_compare_different_order(self, pm):
        """Test that parameter order doesn't matter."""
        assert pm.compare_params("31,34,78", "78,34,31") is True
    
    def test_compare_different_params_returns_false(self, pm):
        """Test that different parameters return False."""
        assert pm.compare_params("31,34,78", "31,34,79") is False
    
    def test_compare_subset_returns_false(self, pm):
        """Test that subsets return False."""
        assert pm.compare_params("31,34", "31,34,78") is False


class TestParameterBatching:
    """Test parameter batching for parallel processing."""
    
    @pytest.fixture
    def pm(self):
        return ParameterManager()
    
    def test_split_into_two_batches(self, pm):
        """Test splitting into two batches."""
        batches = pm.split_params_into_batches("1,2,3,4,5", 2)
        assert len(batches) == 2
        # First batch gets extra parameter (5 % 2 = 1 extra)
        assert pm.parse_params(batches[0]) == [1, 2, 3]
        assert pm.parse_params(batches[1]) == [4, 5]
    
    def test_split_into_three_batches(self, pm):
        """Test splitting into three batches."""
        batches = pm.split_params_into_batches("1,2,3,4,5,6,7", 3)
        assert len(batches) == 3
        # 7 % 3 = 1, so first batch gets extra
        assert pm.parse_params(batches[0]) == [1, 2, 3]
        assert pm.parse_params(batches[1]) == [4, 5]
        assert pm.parse_params(batches[2]) == [6, 7]
    
    def test_split_more_batches_than_params(self, pm):
        """Test splitting with more batches than parameters."""
        batches = pm.split_params_into_batches("1,2", 5)
        assert len(batches) == 2
        assert pm.parse_params(batches[0]) == [1]
        assert pm.parse_params(batches[1]) == [2]
    
    def test_split_even_distribution(self, pm):
        """Test even distribution when possible."""
        batches = pm.split_params_into_batches("1,2,3,4", 2)
        assert len(batches) == 2
        assert pm.parse_params(batches[0]) == [1, 2]
        assert pm.parse_params(batches[1]) == [3, 4]
    
    def test_split_invalid_batch_count_raises(self, pm):
        """Test that invalid batch count raises error."""
        with pytest.raises(ValueError):
            pm.split_params_into_batches("1,2,3", 0)
        
        with pytest.raises(ValueError):
            pm.split_params_into_batches("1,2,3", -1)


class TestArchivalOverrides:
    """Test archival parameter overrides."""
    
    @pytest.fixture
    def pm(self):
        return ParameterManager()
    
    def test_apply_single_override(self, pm):
        """Test applying a single override."""
        result = pm.apply_archival_overrides("31/34/78", {"78": "260649"})
        assert pm.parse_params(result) == [31, 34, 260649]
    
    def test_apply_multiple_overrides(self, pm):
        """Test applying multiple overrides."""
        result = pm.apply_archival_overrides(
            "31/173/260649",
            {"173": "235244", "260649": "263006"}
        )
        assert pm.parse_params(result) == [31, 235244, 263006]
    
    def test_apply_partial_overrides(self, pm):
        """Test that only mapped parameters are overridden."""
        result = pm.apply_archival_overrides(
            "31/34/78",
            {"78": "260649"}  # Only 78 is mapped
        )
        assert pm.parse_params(result) == [31, 34, 260649]
    
    def test_apply_no_overrides_needed(self, pm):
        """Test parameters with no matching overrides."""
        result = pm.apply_archival_overrides("31/34/78", {"99": "999"})
        assert pm.parse_params(result) == [31, 34, 78]


class TestParameterDescriptions:
    """Test parameter description lookup."""
    
    @pytest.fixture
    def pm(self):
        return ParameterManager()
    
    def test_get_known_parameter_description(self, pm):
        """Test getting description of known parameter."""
        desc = pm.get_param_description(31)
        assert 'Geopotential' in desc
    
    def test_get_unknown_parameter_description(self, pm):
        """Test that unknown parameters return ID."""
        desc = pm.get_param_description(99999)
        assert '99999' in desc


class TestParameterEdgeCases:
    """Test edge cases and special scenarios."""
    
    @pytest.fixture
    def pm(self):
        return ParameterManager()
    
    def test_empty_string_raises(self, pm):
        """Test that empty string raises error."""
        with pytest.raises(ValueError):
            pm.parse_params("")
    
    def test_single_slash_raises(self, pm):
        """Test that single slash raises error."""
        with pytest.raises(ValueError):
            pm.parse_params("/")
    
    def test_large_parameter_values(self, pm):
        """Test handling of large parameter values."""
        result = pm.normalize_params("260649/260645/260264")
        assert result == "260649/260645/260264"
    
    def test_string_integers_in_list(self, pm):
        """Test that string integers in list are converted."""
        result = pm.normalize_params(["31", "34", "78"])
        assert result == "31/34/78"


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
