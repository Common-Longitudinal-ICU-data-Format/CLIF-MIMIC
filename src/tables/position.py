# src/tables/position.py
import duckdb
from src.logging_config import setup_logging, get_logger

logger = get_logger('tables.position')


def _map_positions(po_events):
    """Keep the original recorded position alongside its CLIF category."""
    query = """
    SELECT
        CAST(hadm_id AS VARCHAR) as hospitalization_id,
        CAST(time AS TIMESTAMP) as recorded_dttm,
        CAST(value AS VARCHAR) as position_name,
        CAST(
            CASE
                WHEN lower(trim(value)) IN (
                    'prone', 'swimmers position - l', 'swimmers position - r'
                ) THEN 'prone'
                ELSE 'not_prone'
            END AS VARCHAR
        ) as position_category
    FROM po_events
    """
    return duckdb.query(query).df()


def _main():
    from src.utils import convert_tz_to_utc, fetch_mimic_events, save_to_rclif

    logger.info("starting to build clif position table -- ")
    po_events_c = _map_positions(fetch_mimic_events([224093]))
    po_events_c["recorded_dttm"] = convert_tz_to_utc(po_events_c["recorded_dttm"])

    save_to_rclif(po_events_c, "position")
    logger.info("output saved to a parquet file, everything completed for the position table!")

if __name__ == "__main__":
    setup_logging()
    _main()
