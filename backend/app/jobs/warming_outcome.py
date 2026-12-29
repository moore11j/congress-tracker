"""Report preparation failures independently of incomplete source coverage."""


def exit_code(result):
    status = result['status']
    if status == 'partial':
        # Unclassified partial results fail closed. Only a completed batch
        # with no execution errors can report a successful partial run.
        return int(result.get('execution_errors') != 0 or
                   result['completed_scopes'] != result['planned_scopes'])
    return int(status not in {'ok', 'disabled', 'held', 'busy', 'cooldown'})
