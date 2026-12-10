import google.auth
from google.auth.transport.requests import Request

SCOPES = ["https://www.googleapis.com/auth/cloud-platform"]

credentials, project = google.auth.default(scopes=SCOPES)
credentials.refresh(Request())

print("Authentication successful")
print("Google Auth:", google.auth.__version__)
print("Project:", project)