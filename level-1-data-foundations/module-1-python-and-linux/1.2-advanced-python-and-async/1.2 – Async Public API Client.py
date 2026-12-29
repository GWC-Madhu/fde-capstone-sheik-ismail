import asyncio
import aiohttp
import json
import logging
import time

from datetime import datetime, timezone
from pathlib import Path
from typing import Any


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

BASE_URL = "https://jsonplaceholder.typicode.com"

TOTAL_REQUESTS = 50
MAX_CONCURRENT_REQUESTS = 10
REQUEST_TIMEOUT = 15

OUTPUT_FILE = Path("results.json")


# --------------------------------------------------
# LOGGING CONFIGURATION
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# FUNCTION 1: BUILD API URL
# --------------------------------------------------

def build_api_url(api_id: int) -> str:
    """
    Build the API endpoint URL for a specific post.

    Args:
        api_id (int): Unique post ID.

    Returns:
        str: Complete API endpoint URL.

    Example:
        build_api_url(1)

        Returns:
        https://jsonplaceholder.typicode.com/posts/1
    """

    return f"{BASE_URL}/posts/{api_id}"


# --------------------------------------------------
# FUNCTION 2: FETCH ONE API RECORD
# --------------------------------------------------

async def fetch_api(
    session: aiohttp.ClientSession,
    api_id: int,
    semaphore: asyncio.Semaphore
) -> dict[str, Any]:
    """
    Fetch one post from the public API asynchronously.

    The semaphore controls how many requests can execute
    concurrently.

    Args:
        session: Shared aiohttp HTTP session.
        api_id: ID of the post to retrieve.
        semaphore: Limits concurrent API requests.

    Returns:
        dict: A structured result containing:
            - api_id
            - status
            - data
            - error

    Error handling:
        - HTTP errors
        - Request timeout
        - Network/client errors
        - Unexpected exceptions
    """

    url = build_api_url(api_id)

    try:

        async with semaphore:

            async with session.get(url) as response:

                response.raise_for_status()

                data = await response.json()

                logger.info(
                    "Successfully fetched API record %s",
                    api_id
                )

                return {
                    "api_id": api_id,
                    "status": "success",
                    "data": data,
                    "error": None
                }

    except asyncio.TimeoutError:

        logger.error(
            "Request timed out for API ID %s",
            api_id
        )

        return {
            "api_id": api_id,
            "status": "failed",
            "data": None,
            "error": "Request timed out"
        }

    except aiohttp.ClientResponseError as error:

        logger.error(
            "HTTP error for API ID %s: %s",
            api_id,
            error
        )

        return {
            "api_id": api_id,
            "status": "failed",
            "data": None,
            "error": f"HTTP error: {error.status}"
        }

    except aiohttp.ClientError as error:

        logger.error(
            "Network error for API ID %s: %s",
            api_id,
            error
        )

        return {
            "api_id": api_id,
            "status": "failed",
            "data": None,
            "error": str(error)
        }

    except Exception as error:

        logger.exception(
            "Unexpected error for API ID %s",
            api_id
        )

        return {
            "api_id": api_id,
            "status": "failed",
            "data": None,
            "error": str(error)
        }


# --------------------------------------------------
# FUNCTION 3: EXECUTE SEQUENTIAL REQUESTS
# --------------------------------------------------

async def run_sequential(
    session: aiohttp.ClientSession,
    api_ids: list[int]
) -> dict[str, Any]:
    """
    Execute API requests one after another.

    Each request finishes before the next request starts.

    Args:
        session: Shared aiohttp session.
        api_ids: List of post IDs to retrieve.

    Returns:
        dict: Results and execution time.

    Important:
        This is asynchronous code, but the requests are
        intentionally executed sequentially because each
        fetch is awaited inside the loop.
    """

    logger.info("Starting sequential execution...")

    semaphore = asyncio.Semaphore(1)

    start_time = time.perf_counter()

    results = []

    for api_id in api_ids:

        result = await fetch_api(
            session,
            api_id,
            semaphore
        )

        results.append(result)

    end_time = time.perf_counter()

    execution_time = end_time - start_time

    logger.info(
        "Sequential execution completed in %.2f seconds",
        execution_time
    )

    return {
        "execution_type": "sequential",
        "execution_time_seconds": round(
            execution_time, 4
        ),
        "results": results
    }


# --------------------------------------------------
# FUNCTION 4: EXECUTE CONCURRENT REQUESTS
# --------------------------------------------------

async def run_concurrent(
    session: aiohttp.ClientSession,
    api_ids: list[int]
) -> dict[str, Any]:
    """
    Execute multiple API requests concurrently.

    asyncio.gather() schedules multiple asynchronous
    requests so their network waiting periods overlap.

    The semaphore limits the number of requests that
    can be active simultaneously.

    Args:
        session: Shared aiohttp session.
        api_ids: List of post IDs to retrieve.

    Returns:
        dict: Results and execution time.

    Important:
        Concurrent execution does not mean CPU parallelism.
        It allows multiple I/O operations to make progress
        while other requests are waiting for responses.
    """

    logger.info("Starting concurrent execution...")

    semaphore = asyncio.Semaphore(
        MAX_CONCURRENT_REQUESTS
    )

    start_time = time.perf_counter()

    tasks = [
        fetch_api(
            session,
            api_id,
            semaphore
        )
        for api_id in api_ids
    ]

    results = await asyncio.gather(*tasks)

    end_time = time.perf_counter()

    execution_time = end_time - start_time

    logger.info(
        "Concurrent execution completed in %.2f seconds",
        execution_time
    )

    return {
        "execution_type": "concurrent",
        "execution_time_seconds": round(
            execution_time, 4
        ),
        "results": results
    }


# --------------------------------------------------
# FUNCTION 5: GENERATE EXECUTION SUMMARY
# --------------------------------------------------

def generate_summary(
    sequential_result: dict[str, Any],
    concurrent_result: dict[str, Any]
) -> dict[str, Any]:
    """
    Compare sequential and concurrent API execution.

    Args:
        sequential_result: Sequential execution output.
        concurrent_result: Concurrent execution output.

    Returns:
        dict: Execution statistics including:
            - Total requests
            - Successful requests
            - Failed requests
            - Execution times
            - Speed improvement

    Note:
        Speed improvement is calculated as:
            Sequential time / Concurrent time

        If concurrent execution is slower, the ratio
        will be below 1.
    """

    sequential_time = (
        sequential_result["execution_time_seconds"]
    )

    concurrent_time = (
        concurrent_result["execution_time_seconds"]
    )

    sequential_success = sum(
        1 for item in sequential_result["results"]
        if item["status"] == "success"
    )

    sequential_failed = sum(
        1 for item in sequential_result["results"]
        if item["status"] == "failed"
    )

    concurrent_success = sum(
        1 for item in concurrent_result["results"]
        if item["status"] == "success"
    )

    concurrent_failed = sum(
        1 for item in concurrent_result["results"]
        if item["status"] == "failed"
    )

    if concurrent_time > 0:
        speed_ratio = sequential_time / concurrent_time
    else:
        speed_ratio = None

    return {
        "total_requests": TOTAL_REQUESTS,

        "sequential": {
            "successful_requests": sequential_success,
            "failed_requests": sequential_failed,
            "execution_time_seconds": sequential_time
        },

        "concurrent": {
            "successful_requests": concurrent_success,
            "failed_requests": concurrent_failed,
            "execution_time_seconds": concurrent_time
        },

        "speed_improvement_ratio": (
            round(speed_ratio, 2)
            if speed_ratio is not None
            else None
        ),

        "concurrent_faster": (
            concurrent_time < sequential_time
        )
    }


# --------------------------------------------------
# FUNCTION 6: SAVE RESULTS TO JSON
# --------------------------------------------------

def save_results(
    sequential_result: dict[str, Any],
    concurrent_result: dict[str, Any],
    summary: dict[str, Any]
) -> None:
    """
    Save API responses and benchmark statistics to JSON.

    Args:
        sequential_result: Sequential API results.
        concurrent_result: Concurrent API results.
        summary: Execution comparison statistics.

    Returns:
        None.

    The output file is created or overwritten.
    JSON is saved with indentation for readability.
    """

    output_data = {
        "project": "FDE Level 1.2 Async API Client",

        "api_source": BASE_URL,

        "generated_at": datetime.now(
            timezone.utc
        ).isoformat(),

        "sequential_execution": sequential_result,

        "concurrent_execution": concurrent_result,

        "execution_summary": summary
    }

    with OUTPUT_FILE.open(
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            output_data,
            file,
            indent=4
        )

    logger.info(
        "Results successfully saved to %s",
        OUTPUT_FILE
    )


# --------------------------------------------------
# FUNCTION 7: DISPLAY SUMMARY
# --------------------------------------------------

def display_summary(summary: dict[str, Any]) -> None:
    """
    Display the API execution comparison in the terminal.

    Args:
        summary: Execution statistics dictionary.

    Returns:
        None.
    """

    print("\n" + "=" * 55)

    print("        FDE LEVEL 1.2 - API EXECUTION REPORT")

    print("=" * 55)

    print(
        f"Total requests: {summary['total_requests']}"
    )

    print("\nSEQUENTIAL EXECUTION")

    print(
        "Successful:",
        summary["sequential"]["successful_requests"]
    )

    print(
        "Failed:",
        summary["sequential"]["failed_requests"]
    )

    print(
        "Time:",
        summary["sequential"]["execution_time_seconds"],
        "seconds"
    )

    print("\nCONCURRENT EXECUTION")

    print(
        "Successful:",
        summary["concurrent"]["successful_requests"]
    )

    print(
        "Failed:",
        summary["concurrent"]["failed_requests"]
    )

    print(
        "Time:",
        summary["concurrent"]["execution_time_seconds"],
        "seconds"
    )

    print("\nPERFORMANCE COMPARISON")

    print(
        "Speed improvement:",
        summary["speed_improvement_ratio"],
        "x"
        if summary["speed_improvement_ratio"] is not None
        else ""
    )

    print(
        "Concurrent faster:",
        summary["concurrent_faster"]
    )

    print("=" * 55)


# --------------------------------------------------
# FUNCTION 8: MAIN APPLICATION
# --------------------------------------------------

async def main() -> None:
    """
    Main entry point for the Async API Client.

    Workflow:
        1. Generate 50 API IDs.
        2. Create an HTTP session.
        3. Run sequential API requests.
        4. Run concurrent API requests.
        5. Generate execution summary.
        6. Save results to JSON.
        7. Display execution report.

    Returns:
        None.
    """

    logger.info("Starting FDE Level 1.2 project")

    api_ids = list(
        range(1, TOTAL_REQUESTS + 1)
    )

    timeout = aiohttp.ClientTimeout(
        total=REQUEST_TIMEOUT
    )

    async with aiohttp.ClientSession(
        timeout=timeout
    ) as session:

        sequential_result = await run_sequential(
            session,
            api_ids
        )

        concurrent_result = await run_concurrent(
            session,
            api_ids
        )

    summary = generate_summary(
        sequential_result,
        concurrent_result
    )

    save_results(
        sequential_result,
        concurrent_result,
        summary
    )

    display_summary(summary)

    logger.info("Project execution completed")


# --------------------------------------------------
# APPLICATION ENTRY POINT
# --------------------------------------------------

if __name__ == "__main__":

    try:

        asyncio.run(main())

    except KeyboardInterrupt:

        logger.warning(
            "Application execution interrupted by user"
        )

    except Exception:

        logger.exception(
            "Application failed unexpectedly"
        )
