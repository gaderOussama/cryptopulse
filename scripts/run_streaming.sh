#!/bin/bash
# =============================================================================
# run_streaming.sh — Supervisor for Binance producer + stream processor
# =============================================================================
# Runs both processes in parallel. If either crashes, this script exits
# allowing Docker's restart policy to restart the container.
# =============================================================================

set -e

echo "Starting CryptoPulse streaming services..."

# Start the Binance WebSocket producer in the background
python -m streaming.binance_producer &
PRODUCER_PID=$!
echo "  Binance producer started (PID: $PRODUCER_PID)"

# Start the stream processor (Kafka consumer -> OHLCV -> PostgreSQL)
python -m streaming.stream_processor &
PROCESSOR_PID=$!
echo "  Stream processor started (PID: $PROCESSOR_PID)"

# Wait for either process to exit
wait -n $PRODUCER_PID $PROCESSOR_PID
EXIT_CODE=$?

echo "A streaming process exited with code $EXIT_CODE. Stopping all processes..."

# Kill remaining processes
kill $PRODUCER_PID $PROCESSOR_PID 2>/dev/null || true
wait $PRODUCER_PID $PROCESSOR_PID 2>/dev/null || true

exit $EXIT_CODE
