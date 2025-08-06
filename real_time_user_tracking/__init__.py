"""
Real-time User Tracking System

A comprehensive system for tracking user behavior in music streaming applications.
Includes event generation, Kafka streaming, and Spark analytics.
"""

__version__ = "0.1.0"
__author__ = "Your Name"

# Import main classes for easy access
try:
    from .models.search_models import SearchPerformed, SearchResultClicked
    from .models.metadata import ActionMetadata, DeviceType, NetworkType
    from .data_producers.search_data_generator import SearchDataGenerator
    
    __all__ = [
        "SearchPerformed",
        "SearchResultClicked", 
        "ActionMetadata",
        "DeviceType",
        "NetworkType",
        "SearchDataGenerator"
    ]
except ImportError:
    # Graceful handling if modules aren't available
    __all__ = []
