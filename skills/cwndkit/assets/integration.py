from cwndkit import Job, ResourceKey


async def evaluate(client, task_id, payload, validate):
    job = Job(
        task_id,
        "/chat/completions",
        "POST",
        payload,
        resource=ResourceKey("api", "research", "chat"),
        workload_class="short",
    )
    return await client.request(job, validate=validate)
