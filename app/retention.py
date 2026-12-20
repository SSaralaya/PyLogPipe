from app.config import settings
from app.elasticsearch_client import client


def setup_retention_policy():
    """
    Configure Elasticsearch ILM retention policy.

    1. Create or update the ILM policy.
    2. Attach it to the index template for future indices.
    3. Attach it to existing indices.
    """

    retention_days = settings.log_retention_days
    policy_name = settings.es_log_ilm_policy
    index_pattern = f"{settings.index_prefix}-*"

    # Step 1: Create or update the ILM policy.
    policy = {
        "phases": {
            "delete": {
                "min_age": f"{retention_days}d",
                "actions": {
                    "delete": {}
                }
            }
        }
    }

    client.ilm.put_lifecycle(
        name=policy_name,
        policy=policy
    )

    # Step 2: Create or update the index template.
    # Future indices matching index_pattern will inherit this policy.
    client.indices.put_index_template(
        name=f"{settings.index_prefix}-template",
        index_patterns=[index_pattern],
        template={
            "settings": {
                "index.lifecycle.name": policy_name
            }
        }
    )

    # Step 3: Attach the policy to indices that already exist.
    client.indices.put_settings(
        index=index_pattern,
        settings={
            "index.lifecycle.name": policy_name
        },
        allow_no_indices=True,
        ignore_unavailable=True
    )

    print(
        f"Elasticsearch ILM policy configured: "
        f"{policy_name}, retention={retention_days} days"
    )