from dagster import HookContext, failure_hook

from workflow.shared.notifications.slack import Slack


@failure_hook()
def send_slack_failure_notification(context: HookContext) -> None:
    Slack().send(
        text=(
            f":red_circle: *Erro no Job `{context.job_name}`*\n"
            f"*Op:* `{context.op.name}`\n"
            f"*Tipo:* `{type(context.op_exception).__name__}`\n"
        )
    )
