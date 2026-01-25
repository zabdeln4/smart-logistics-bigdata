#!/bin/bash

while getopts "i:" opt; do
  case $opt in
    i) ITEM=$OPTARG ;;
    *) echo "Invalid option"; exit 1 ;;
  esac
done

run_ingest() {
  docker exec -it spark-master /spark/bin/spark-submit /spark/spark/batch_01_ingest.py
}

run_asset_utilization() {
  docker exec -it spark-master /spark/bin/spark-submit /spark/spark/batch_02_asset_utilization.py
}

run_top_delay_reasons() {
  docker exec -it spark-master /spark/bin/spark-submit /spark/spark/batch_03_top_delay_reasons.py
}

run_route_ranking() {
  docker exec -it spark-master /spark/bin/spark-submit /spark/spark/batch_04_route_ranking.py
}

case $ITEM in
  all)
    run_ingest
    run_asset_utilization
    run_top_delay_reasons
    run_route_ranking
    ;;
  ingest)
    run_ingest
    ;;
  asset_utilization)
    run_asset_utilization
    ;;
  top_delay_reasons)
    run_top_delay_reasons
    ;;
  route_ranking)
    run_route_ranking
    ;;
  *)
    echo "Usage:"
    echo "bash run_batch_pipeline.sh -i all"
    echo "bash run_batch_pipeline.sh -i ingest"
    echo "bash run_batch_pipeline.sh -i asset_utilization"
    echo "bash run_batch_pipeline.sh -i top_delay_reasons"
    echo "bash run_batch_pipeline.sh -i route_ranking"
    exit 1
    ;;
esac

