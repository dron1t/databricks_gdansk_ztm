def assert_job(job):
    assert job["trigger"]["file_arrival"]["url"].endswith("endpoint=gps_positions/")
    previous = []
    for task, key in zip(job["tasks"], ["ingest", "transform", "quality"], strict=True):
        assert task["task_key"] == key
        assert task.get("depends_on", []) == previous
        assert "existing_cluster_id" not in task and "new_cluster" not in task
        assert task["max_retries"] >= 1
        previous = [{"task_key": key}]


def assert_execution(spec, result):
    retries = {task["task_key"]: task["max_retries"] for task in spec["tasks"]}
    assert result["retries"] == retries
    assert result["initial"] == result["replayed"] > 0
    assert result["after"] > result["before"]
    assert result["attempt"] == 1
    assert result["unquarantined"] == 0
    assert result["states"] and set(result["states"]) == {"SUCCESS"}
    assert result["gate"] == "SUCCESS"
