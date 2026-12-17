#!/usr/bin/env python3
"""
Pipeline Runner for NPD Payer Slurp

Executes pipeline steps by number, loading configuration from .env file.

Usage:
    python go.py <step_number>

Example:
    python go.py 10
"""

import sys
import subprocess
import logging
from pathlib import Path
from dotenv import load_dotenv
import os


class StepRunner:
    """Manages execution of pipeline steps."""

    # Map step numbers to their corresponding script files
    STEP_MAP = {
        10: 'step_10_download.py',
        20: 'step_20_classify.py',
        30: 'step_30_split.py',
        40: 'step_40_validate.py',   # Phase 2: GX/inlaw validation (advisory)
        50: 'merge_shards.py',       # Merge per-shard report CSVs (parallel 20/30)
    }

    @staticmethod
    def _seed_csv() -> str:
        """Resolve the Step-10 seed CSV path.

        In a sharded AWS Batch ARRAY job, each child element harvests one
        host-disjoint shard produced by make_shards.py. The container's fixed
        `python go.py` entrypoint cannot template a per-index filename in a
        shell, so when SHARD_PREFIX is set we resolve the seed from the
        Batch-injected array index:

            f"{SHARD_PREFIX}{AWS_BATCH_JOB_ARRAY_INDEX}.csv"   (e.g. payer_shard_3.csv)

        Outside an array job (SHARD_PREFIX unset, or no array index present),
        behaviour is unchanged: STARTING_URLS_CSV, defaulting to
        payer_url_list.csv. This keeps the canary and single-serial runs intact.
        """
        shard_prefix = os.getenv('SHARD_PREFIX')
        array_index = os.getenv('AWS_BATCH_JOB_ARRAY_INDEX')
        if shard_prefix and array_index is not None:
            return f"{shard_prefix}{array_index}.csv"
        return os.getenv('STARTING_URLS_CSV', 'payer_url_list.csv')

    @staticmethod
    def _positional_args(*, step_number: int) -> list:
        """Build the positional CLI args each step expects, sourced from .env.
        Every step's args are defined here (documented in example.env)."""
        raw_root = os.getenv('OUTPUT_DIRECTORY', 'payer_raw_data_cache')
        split_root = os.getenv('SPLIT_OUTPUT_DIRECTORY', 'payer_split_data')
        if step_number == 10:
            return [StepRunner._seed_csv(), raw_root]
        if step_number == 20:
            return [raw_root, split_root]
        if step_number == 30:
            return [raw_root, split_root]
        if step_number == 40:
            return [split_root]
        if step_number == 50:
            return [split_root]
        return []

    @staticmethod
    def run_step(*, step_number: int) -> int:
        """
        Run a pipeline step by number.

        Args:
            step_number: The step number to execute

        Returns:
            Exit code from the step execution
        """
        # Check if step exists
        if step_number not in StepRunner.STEP_MAP:
            logging.error(f"go.py Error: Step {step_number} is not defined")
            logging.error(f"Available steps: {sorted(StepRunner.STEP_MAP.keys())}")
            return 1

        step_file = StepRunner.STEP_MAP[step_number]

        # AC23: the validation datapath (Step 40) requires Python 3.10-3.13
        # (Great Expectations / inlaw do not support 3.14+). Refuse EARLY with a
        # clear, actionable message rather than crash inside a third-party import.
        if step_number == 40:
            from pyversion_guard import is_supported_python, support_message
            if not is_supported_python():
                logging.error("go.py Error: " + support_message())
                return 1

        # Check if step file exists
        if not Path(step_file).exists():
            logging.error(f"go.py Error: Step file {step_file} not found")
            return 1

        # Load configuration from .env
        load_dotenv()

        args = StepRunner._positional_args(step_number=step_number)

        logging.info("=" * 70)
        logging.info(f"NPD Payer Slurp - Running Step {step_number}")
        logging.info(f"Script: {step_file}")
        logging.info(f"Args from .env: {args}")
        logging.info("=" * 70)

        # Execute the step (same idiom for every step)
        result = subprocess.run(
            [sys.executable, step_file, *args],
            cwd=Path.cwd()
        )

        return result.returncode


def main():
    """Main entry point for the runner."""
    # Set up logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(message)s'
    )
    
    # Check command-line arguments
    if len(sys.argv) != 2:
        logging.error("go.py Error: Usage: python go.py <step_number>")
        logging.error("Example: python go.py 10")
        sys.exit(1)
    
    # Parse step number
    try:
        step_number = int(sys.argv[1])
    except ValueError:
        logging.error(f"go.py Error: Step number must be an integer, got: {sys.argv[1]}")
        sys.exit(1)
    
    # Run the step
    exit_code = StepRunner.run_step(step_number=step_number)
    sys.exit(exit_code)


if __name__ == '__main__':
    main()
