import os
import json
import asyncio
import hypersync
import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path
from hypersync import ClientConfig, Query, LogSelection, FieldSelection, LogField, StreamConfig

CHECKPOINT_FILE = Path("checkpoint.json")
DATA_DIR = Path("data")
DATA_DIR.mkdir(exist_ok=True)

async def main():
    # Load checkpoint
    if CHECKPOINT_FILE.exists():
        checkpoint = json.loads(CHECKPOINT_FILE.read_text())
        from_block = checkpoint["next_block"]
        total_rows = checkpoint["total_rows"]
    else:
        from_block = 0
        total_rows = 0

    client = hypersync.HypersyncClient(ClientConfig(
        url="https://bsc.hypersync.xyz",
        api_token=os.environ["ENVIO_API_TOKEN"]
    ))
    
    factory = "0xcA143Ce32Fe78f1f7019d7d551a6402fC5350c73"
    topic0 = "0x0d3648bd0f6ba80134a33ba9275ac585d9d315f0ad8355cddefde31afa28d0e9"
    
    query = Query(
        from_block=from_block,
        logs=[LogSelection(address=[factory], topics=[[topic0]])],
        field_selection=FieldSelection(
            log=[
                LogField.BLOCK_NUMBER,
                LogField.TRANSACTION_HASH,
                LogField.ADDRESS,
                LogField.DATA,
                LogField.TOPIC0,
                LogField.TOPIC1,
                LogField.TOPIC2,
            ]
        )
    )
    
    print(f"Starting stream from block {from_block}...")
    
    # Stream data incrementally
    receiver = await client.stream_arrow(query, StreamConfig())
    
    parquet_file = DATA_DIR / "logs.parquet"
    writer = None
    
    while True:
        res = await receiver.recv()
        if res is None:
            break
        
        # Process each batch
        for batch in res.data.logs:
            if batch.num_rows == 0:
                continue
            
            total_rows += batch.num_rows
            
            # Create or append to parquet file
            if writer is None:
                writer = pq.ParquetWriter(str(parquet_file), batch.schema)
            writer.write_table(batch)
        
        # Save checkpoint after each response
        checkpoint = {
            "next_block": res.next_block,
            "total_rows": total_rows,
            "archive_height": res.archive_height
        }
        CHECKPOINT_FILE.write_text(json.dumps(checkpoint, indent=2))
        print(f"Checkpoint: block {res.next_block}, rows {total_rows}")
    
    if writer:
        writer.close()
    
    print(f"Done! Total rows: {total_rows}")
    print(f"Data saved to {parquet_file}")
    
    # Clean up checkpoint on completion
    if CHECKPOINT_FILE.exists():
        CHECKPOINT_FILE.unlink()

if __name__ == "__main__":
    asyncio.run(main())