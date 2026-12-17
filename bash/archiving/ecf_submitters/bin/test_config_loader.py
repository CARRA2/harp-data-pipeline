"""
Test suite for config_loader module

Tests YAML configuration loading, inheritance resolution, and validation.
"""

import pytest
from pathlib import Path
from config_loader import ConfigLoader


class TestConfigLoaderBasic:
    """Test basic configuration loading."""
    
    @pytest.fixture
    def loader(self):
        """Create a ConfigLoader instance."""
        return ConfigLoader()
    
    def test_config_loads_successfully(self, loader):
        """Test that configuration loads without errors."""
        assert loader.config is not None
        assert isinstance(loader.config, dict)
    
    def test_config_has_required_sections(self, loader):
        """Test that configuration has all required sections."""
        assert 'processing_types' in loader.config
        assert 'parameter_sets' in loader.config
        assert 'job_definitions' in loader.config
    
    def test_validate_returns_true(self, loader):
        """Test that validation passes for valid config."""
        assert loader.validate() is True


class TestProcessingTypes:
    """Test processing types configuration."""
    
    @pytest.fixture
    def loader(self):
        return ConfigLoader()
    
    def test_get_processing_types(self, loader):
        """Test getting processing types."""
        types = loader.get_processing_types()
        assert isinstance(types, dict)
        assert len(types) > 0
    
    def test_processing_type_exists(self, loader):
        """Test that expected processing types exist."""
        types = loader.list_processing_types()
        assert 'daily-sums' in types
        assert 'monthly-means-analysis' in types
    
    def test_list_processing_types(self, loader):
        """Test listing processing types."""
        types = loader.list_processing_types()
        assert isinstance(types, list)
        assert len(types) >= 7


class TestParameterSets:
    """Test parameter set configuration."""
    
    @pytest.fixture
    def loader(self):
        return ConfigLoader()
    
    def test_list_parameter_sets(self, loader):
        """Test listing parameter sets."""
        sets = loader.list_parameter_sets()
        assert isinstance(sets, list)
        assert 'default' in sets
        assert 'test_small' in sets
    
    def test_get_default_parameter_set(self, loader):
        """Test loading default parameter set."""
        params = loader.get_parameter_set('default')
        assert params is not None
        assert 'analysis' in params
        assert 'forecast' in params
    
    def test_get_test_small_parameter_set(self, loader):
        """Test loading test_small parameter set."""
        params = loader.get_parameter_set('test_small')
        assert params is not None
        assert 'analysis' in params
        assert 'forecast' in params
    
    def test_nonexistent_parameter_set_raises(self, loader):
        """Test that accessing nonexistent parameter set raises error."""
        with pytest.raises(ValueError):
            loader.get_parameter_set('nonexistent')


class TestInheritance:
    """Test parameter set inheritance resolution."""
    
    @pytest.fixture
    def loader(self):
        return ConfigLoader()
    
    def test_test_small_inherits_from_default(self, loader):
        """Test that test_small inherits from default."""
        default = loader.get_parameter_set('default')
        test_small = loader.get_parameter_set('test_small')
        
        # test_small should have inherited properties
        assert 'analysis' in test_small
        assert 'forecast' in test_small
    
    def test_inheritance_override_works(self, loader):
        """Test that child overrides parent values."""
        default = loader.get_parameter_set('default')
        test_small = loader.get_parameter_set('test_small')
        
        # test_small should have smaller parameter lists
        assert len(test_small['analysis']['sfc']) < len(default['analysis']['sfc'])
    
    def test_nested_inheritance(self, loader):
        """Test nested inheritance (test_minimal inherits from test_small)."""
        test_small = loader.get_parameter_set('test_small')
        test_minimal = loader.get_parameter_set('test_minimal')
        
        # test_minimal should have smallest lists
        assert len(test_minimal['analysis']['sfc']) <= len(test_small['analysis']['sfc'])


class TestJobDefinitions:
    """Test job definition configuration."""
    
    @pytest.fixture
    def loader(self):
        return ConfigLoader()
    
    def test_list_job_definitions(self, loader):
        """Test listing job definitions."""
        defs = loader.list_job_definitions()
        assert isinstance(defs, list)
        assert 'default' in defs
    
    def test_get_default_job_definition(self, loader):
        """Test loading default job definition."""
        job = loader.get_job_definition('default')
        assert job is not None
        assert 'description' in job
    
    def test_job_definition_has_attributes(self, loader):
        """Test that job definitions have expected attributes."""
        job = loader.get_job_definition('default')
        assert 'max_period_batches' in job
        assert 'submit_timeout' in job


class TestConfigurationIntegrity:
    """Test overall configuration integrity."""
    
    @pytest.fixture
    def loader(self):
        return ConfigLoader()
    
    def test_all_parameter_sets_valid(self, loader):
        """Test that all parameter sets can be loaded."""
        for param_set in loader.list_parameter_sets():
            params = loader.get_parameter_set(param_set)
            assert params is not None
    
    def test_all_job_definitions_valid(self, loader):
        """Test that all job definitions can be loaded."""
        for job_def in loader.list_job_definitions():
            job = loader.get_job_definition(job_def)
            assert job is not None
    
    def test_configuration_is_consistent(self, loader):
        """Test that configuration is internally consistent."""
        loader.validate()  # Should not raise
        
        # All processing types should be enabled
        for ptype in loader.get_processing_types().values():
            assert ptype.get('enabled', True) is True


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
