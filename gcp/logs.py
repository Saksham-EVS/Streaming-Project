# from google.cloud import logging_v2

# def get_logs(project_id, filter_string):
#     client = logging_v2.Client(project=project_id)
#     entries = client.list_entries(filter_=filter_string)
#     return [e.payload for e in entries]
