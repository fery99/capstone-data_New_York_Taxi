"""New York Taxi ETL pipeline package.

A modular, container-ready ETL pipeline that flows the NYC Yellow Taxi
trip data (January 2026) from source to an analytics-ready data mart:

    extract -> transform -> load -> data quality check

See ``app.main`` for the command line entry point and ``app.pipeline`` for
the orchestrator that runs every stage in order.
"""

__version__ = "1.0.0"
