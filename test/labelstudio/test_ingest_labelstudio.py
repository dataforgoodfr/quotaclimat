import pytest
import pandas as pd
import numpy as np
from unittest.mock import Mock, patch, MagicMock
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.dialects.postgresql import insert as pg_insert

# Import your module
import quotaclimat.data_ingestion.labelstudio.ingest_labelstudio as ls
from quotaclimat.data_ingestion.labelstudio import models



def test_corlab_perimeter_reads_only_the_corlab_project():
    # The Corlab database must never receive the annotations of the other countries (db_config):
    # only the Corlab Label Studio project (25) is read.
    from quotaclimat.data_ingestion.labelstudio.configs import (
        db_config_corlab_perimeter,
    )

    assert db_config_corlab_perimeter == [
        {"database": "labelstudio", "countries": {25: "corlab"}}
    ]
