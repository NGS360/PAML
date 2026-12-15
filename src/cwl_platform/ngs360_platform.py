"""
NGS360 / GA4GH WES Platform class

This module implements the Platform abstract base class using the GA4GH
Workflow Execution Service (WES) API.
"""

import os
import json
import logging
from urllib.parse import urljoin
import requests

from .base_platform import Platform


class WESTask:
    """
    WES Task class to encapsulate task functionality
    """

    def __init__(self, run_id, name, **kwargs):
        self.run_id = run_id
        self.name = name
        self.state = kwargs.get("state")
        self.outputs = kwargs.get("outputs") or {}
        self.inputs = kwargs.get("inputs") or {}

    def to_dict(self):
        """Convert to dictionary"""
        return {
            "run_id": self.run_id,
            "name": self.name,
            "state": self.state,
            "outputs": self.outputs,
            "inputs": self.inputs,
        }

    @classmethod
    def from_dict(cls, task_dict):
        """Convert from dictionary"""
        return cls(
            task_dict["run_id"],
            task_dict["name"],
            state=task_dict.get("state"),
            outputs=task_dict.get("outputs"),
            inputs=task_dict.get("inputs"),
        )


class NGS360Project():
    """
    NGS360 Project class to encapsulate project functionality
    """

    def __init__(self, project_id, name):
        self.project_id = project_id
        self.name = name


class NGS360Platform(Platform):
    """ NGS360 + GA4GH WES Platform class """

    # WES API state mapping to Platform states
    STATE_MAP = {
        "UNKNOWN": "Unknown",
        "QUEUED": "Queued",
        "INITIALIZING": "Queued",
        "RUNNING": "Running",
        "PAUSED": "Running",
        "COMPLETE": "Complete",
        "EXECUTOR_ERROR": "Failed",
        "SYSTEM_ERROR": "Failed",
        "CANCELED": "Cancelled",
        "CANCELING": "Cancelled",
    }

    # Maximum page size accepted by the WES ListRuns endpoint. The service
    # defaults page_size to 10 and caps it at 100, so request the max to keep
    # the number of round-trips down while paginating.
    MAX_PAGE_SIZE = 100

    def __init__(self, name):
        """
        Initialize WES Platform
        """
        super().__init__(name)
        self.logger = logging.getLogger(__name__)

        self.ga4gh_api_endpoint = None

        self.ngs360_endpoint = None
        self._ngs360_auth_config = {}

        self.projects = {}  # Map project names to project objects
        self.workflows = {}  # Map workflow names to workflow objects
        self.files = {}  # Map file paths to file objects

    def connect(self, **kwargs):
        """
        Connect to the GA4GH WES API

        :param kwargs: Connection parameters
            - api_endpoint: WES API endpoint URL
            - ngs360_auth_token: Authentication token for the WES API
        """
        self.connected = False

        # Get the endpoint from the kwargs or environment variable
        self.ga4gh_api_endpoint = kwargs.get(
            "api_endpoint", os.environ.get("WES_API_ENDPOINT"))
        if not self.ga4gh_api_endpoint:
            raise ValueError("WES API endpoint URL is required")

        # Set up auth token as auth
        auth_token = kwargs.get(
            "ngs360_auth_token",
            os.environ.get("NGS360_AUTH_TOKEN")
        )
        if auth_token:
            self._ngs360_auth_config['token'] = auth_token
        else:
            raise ValueError("NGS360 AUTH TOKEN is required")

        # Test connection by getting service info
        try:
            response = self._make_request("GET", "service-info")
            self.logger.info(
                "Connected to WES API: %s",
                response.get('workflow_type_versions', {})
            )
        except requests.RequestException as e:
            self.logger.error("Failed to connect to WES API: %s", e)
            return False
        except (ValueError, KeyError) as e:
            self.logger.error("Invalid response from WES API: %s", e)
            return False

        # Get the endpoint from the kwargs or environment variable
        self.ngs360_endpoint = kwargs.get(
            "ngs360_endpoint", os.environ.get("NGS360_API_ENDPOINT"))
        if not self.ngs360_endpoint:
            raise ValueError("NGS360 API endpoint URL is required")

        # Test connection by getting current user info
        try:
            response = requests.get(
                f"{self.ngs360_endpoint}/api/v1/auth/me",
                headers=self._auth_headers(),
                timeout=30
            )
            response.raise_for_status()
            self.logger.info("Connected to NGS360 API")
            self.connected = True
        except requests.RequestException as e:
            self.logger.error("Failed to connect to NGS360 API: %s", e)

        return self.connected

    def _auth_headers(self):
        """
        Build the Authorization header carrying the NGS360 auth token

        :return: Dictionary of HTTP headers
        """
        headers = {}
        if 'token' in self._ngs360_auth_config:
            headers["Authorization"] = f"Bearer {self._ngs360_auth_config['token']}"
        return headers

    def _make_request(self, method, path, **kwargs):
        """
        Make a request to the WES API

        :param method: HTTP method (GET, POST, etc.)
        :param path: API path
        :param data: Request data
        :param files: Files to upload
        :param params: Query parameters
        :return: Response JSON
        """
        # Ensure path doesn't start with a slash to avoid urljoin issues
        if path.startswith("/"):
            path = path[1:]

        # Make sure the API endpoint ends with a slash for proper joining
        endpoint = self.ga4gh_api_endpoint
        if not endpoint.endswith("/"):
            endpoint = endpoint + "/"

        url = urljoin(endpoint, path)

        response = requests.request(
            method=method,
            url=url,
            headers=self._auth_headers(),
            data=kwargs.get('data'),
            files=kwargs.get('files'),
            params=kwargs.get('params'),
            timeout=120
        )

        response.raise_for_status()

        if response.content:
            return response.json()

        return {}

    # File methods
    def copy_file(self, file, destination_project, file_path=None):
        """
        Copy a single file from one project to another.

        Note: GA4GH WES/NGS360 API doesn't support direct file copy operations.

        :param file: The file to copy
        :param destination_project: The destination project to copy the file to
        :param file_path: Optional destination folder path in the destination project
        :return: The file path (unchanged) since WES doesn't manage files directly
        """
        self.logger.warning("WES API doesn't support direct file copy operations")
        return file

    def copy_folder(self, source_project, source_folder, destination_project):
        """
        Copy source folder to destination project

        Note: WES API doesn't have a direct concept of folders, so this is a no-op
        """
        self.logger.warning("WES API doesn't support folder operations directly")

    def download_file(self, file, dest_folder):
        """
        Download a file to a local directory

        :param file: File ID to download
        :param dest_folder: Destination folder to download file to
        :return: Name of local file downloaded or None
        """
        if not file or not dest_folder:
            return None

        # In WES context, file might be a URL
        if file.startswith("http"):
            filename = os.path.basename(file)
            dest_path = os.path.join(dest_folder, filename)

            response = requests.get(file, stream=True, timeout=120)
            response.raise_for_status()

            with open(dest_path, "wb") as f:
                for chunk in response.iter_content(chunk_size=8192):
                    f.write(chunk)

            return dest_path

        self.logger.error("Unsupported file format: %s", file)
        return None

    def export_file(self, file, bucket_name, prefix):
        """
        Use platform specific functionality to copy a file from a platform to an S3 bucket.

        :param file: File to export
        :param bucket_name: S3 bucket name
        :param prefix: Destination S3 folder to export file to, path/to/folder
        :return: s3 file path or None
        """
        self.logger.warning("WES API doesn't support direct S3 export")

    def get_file_id(self, project, file_path):
        """
        Get a file id by its full path name

        Note: WES API doesn't have a direct concept of files, so no lookup is made.
        The file_path argument is returned unchanged.
        """
        return file_path

    def get_files(self, project, filters=None):
        """
        Retrieve files in a project matching the filter criteria

        Note: WES API doesn't have a direct concept of files, so this returns an empty list

        :param project: Project to search for files
        :param filters: Dictionary containing filter criteria
        :return: List of tuples (full_path, file_id) matching filter criteria
        """
        self.logger.warning("WES API doesn't support listing files")
        return []

    def get_folder_id(self, project, folder_path):
        """
        Get a folder id by its full path name

        Note: WES API doesn't have a direct concept of folders, so no lookup is made.
        The folder_path argument is returned unchanged.
        """
        return folder_path

    def rename_file(self, fileid, new_filename):
        """
        Rename a file to new_filename.

        Note: WES API doesn't have a direct concept of files, so this is a no-op
        """
        self.logger.warning("WES API doesn't support file operations")

    def roll_file(self, project, file_name):
        """
        Roll (find and rename) a file in a project.

        Note: WES API doesn't have a direct concept of files, so this is a no-op
        """
        self.logger.warning("WES API doesn't support file operations")

    def stage_output_files(self, project, output_files):
        """
        Stage output files to a project

        Note: WES API doesn't have a direct concept of files, so this is a no-op
        """
        self.logger.warning("WES API doesn't support file staging operations")

    def upload_file(
        self,
        filename,
        project,
        dest_folder=None,
        destination_filename=None,
        overwrite=False,
    ):
        """
        Upload a local file to project

        :param filename: filename of local file to be uploaded.
        :param project: project that the file is uploaded to.
        :param dest_folder: The target path to the folder that file will be uploaded to. None will upload to root.
        :param destination_filename: File name after uploaded to destination folder.
        :param overwrite: Overwrite the file if it already exists.
        :return: ID of uploaded file.
        """

        if dest_folder and dest_folder.startswith('/'):
            dest_folder = dest_folder[1:]

        with open(filename, "rb") as f:
            response = requests.post(
                f"{self.ngs360_endpoint}/api/v1/files/upload",
                headers=self._auth_headers(),
                data={
                    "filename": destination_filename or os.path.basename(filename),
                    "project_id": project["project_id"],
                    "relative_path": dest_folder,
                    "overwrite": overwrite,
                },
                files={"content": f},
                timeout=120,
            )

        if response.status_code == 201:
            file_info = response.json()
            return f"ngs360://{file_info['id']}"

        self.logger.error("Error uploading file: %s", response.status_code)
        self.logger.error(response.text)
        return None

    # Task/Workflow methods
    def copy_workflow(self, src_workflow, destination_project):
        """
        Return the id of the destination project's latest version of a workflow.

        If the project already has a workflow with the source's name, that workflow
        is used, whatever its source. Otherwise the source is copied into the project,
        with all of its versions.

        :param src_workflow: The workflow to copy
        :param destination_project: The project to copy the workflow to
        :return: The id of the project's latest version of the workflow. submit_task
            must be given this id. None if the workflow could not be found or copied.
        """
        api = f"{self.ngs360_endpoint}/api/v1"
        headers = self._auth_headers()
        project_id = destination_project.get("project_id")

        # Look up the name of the requested workflow
        source_response = requests.get(
            f"{api}/workflows/{src_workflow}",
            headers=headers, timeout=30
        )
        if source_response.status_code != 200:
            self.logger.error(
                "Failed to fetch workflow %s: HTTP %s",
                src_workflow, source_response.status_code,
            )
            return None
        name = source_response.json()['name']

        # Use the project's workflow with this name, if it has one
        existing_response = requests.get(
            f"{api}/projects/{project_id}/workflows",
            params={"name": name},
            headers=headers, timeout=30
        )
        if existing_response.status_code == 200 and existing_response.json():
            return self._latest_version_id(existing_response.json()[0])

        # Otherwise copy the source workflow into the project
        response = requests.post(
            f"{api}/projects/{project_id}/workflows/copy",
            json={"source_workflow_id": str(src_workflow)},
            headers=headers, timeout=30
        )
        if response.status_code not in (200, 201):
            self.logger.error(
                "Failed to copy workflow %s into project %s: HTTP %s",
                src_workflow, project_id, response.status_code,
            )
            return None
        return self._latest_version_id(response.json())

    @staticmethod
    def _latest_version_id(workflow: dict) -> str | None:
        """ The id of the highest-numbered version of a workflow, or None if it has none """
        versions = workflow.get("versions") or []
        if not versions:
            return None
        return str(max(versions, key=lambda v: v["version"])["id"])

    def copy_workflows(self, reference_project, destination_project):
        """
        Copy all workflows from the reference_project to project

        Note: WES API doesn't have a direct concept of projects, so this returns an empty list
        """
        return []

    def get_workflows(self, project):
        """
        Get workflows in a project

        Note: WES API doesn't have a direct concept of projects, so this returns an empty list
        """
        return []

    def delete_task(self, task):
        """
        Delete a task/workflow/process

        :param task: WESTask object
        :return: True if successful, False otherwise
        """
        if not task or not hasattr(task, "run_id"):
            return False

        try:
            self._make_request("DELETE", f"runs/{task.run_id}")
            return True
        except requests.RequestException as e:
            self.logger.error("Failed to delete task: %s", e)
            return False

    def get_current_task(self):
        """
        Get the current task

        Note: WES API doesn't have a concept of current task, so this returns None
        """
        return None

    def get_task_cost(self, task):
        """
        Return task cost

        Note: WES API doesn't provide cost information, so this returns None
        """
        return None

    def get_task_input(self, task, input_name):
        """
        Retrieve the input field of the task

        :param task: WESTask object
        :param input_name: Name of the input field
        :return: Value of the input field or None
        """
        if not task or not hasattr(task, "inputs"):
            return None

        return task.inputs.get(input_name)

    def get_task_state(self, task, refresh=False):
        """
        Get workflow/task state

        :param task: WESTask object
        :param refresh: Refresh task state before returning (Default: False)
        :return: The state of the task (Queued, Running, Complete, Failed, Cancelled)
        """
        if not task or not hasattr(task, "run_id"):
            return "Unknown"

        if refresh:
            try:
                response = self._make_request("GET", f"runs/{task.run_id}")
                wes_state = response.get("state", "UNKNOWN")
                task.state = self.STATE_MAP.get(wes_state, "Unknown")
                task.outputs = response.get("outputs", {})
            except requests.RequestException as e:
                self.logger.error("Failed to refresh task state: %s", e)
                return "Unknown"
            except (ValueError, KeyError) as e:
                self.logger.error("Invalid response format for task state: %s", e)
                return "Unknown"

        return task.state or "Unknown"

    def get_task_output(self, task, output_name):
        """
        Retrieve the output field of the task

        :param task: WESTask object
        :param output_name: Name of the output field
        :return: Value of the output field or None
        """
        if not task or not hasattr(task, "run_id"):
            return None
        try:
            response = self._make_request("GET", f"runs/{task.run_id}")
            task.outputs = response.get("outputs", {})
            task.output_mapping = task.outputs.get("output_mapping",{})
            return task.output_mapping.get(output_name)
        except requests.RequestException as e:
            self.logger.error("Failed to get task output: %s", e)
            return None
        except (ValueError, KeyError, AttributeError) as e:
            self.logger.error("Invalid response format for task output: %s", e)
            return None

    def get_task_outputs(self, task):
        """
        Return a list of output fields of the task

        :param task: WESTask object
        :return: List of output field names. Returns None if the task is invalid,
            and an empty list if the output lookup fails.
        """
        if not task or not hasattr(task, "run_id"):
            return None
        try:
            response = self._make_request("GET", f"runs/{task.run_id}")
            task.outputs = response.get("outputs", {})
            task.output_mapping = task.outputs.get("output_mapping",{})
        except requests.RequestException as e:
            self.logger.error("Failed to get task outputs: %s", e)
            return []
        except (ValueError, KeyError, AttributeError) as e:
            self.logger.error("Invalid response format for task outputs: %s", e)
            return []

        return list(task.output_mapping.keys())

    def get_task_output_filename(self, task, output_name):
        """
        Retrieve the output field of the task and return filename
        NOTE: This method is deprecated as of v0.2.5 of PAML.  Will be removed in v1.0.

        :param task: WESTask object
        :param output_name: Name of the output field
        :return: Filename of the output field or None
        """
        output = self.get_task_output(task, output_name)
        if not output:
            return None

        # If output is a URL, extract the filename
        if isinstance(output, list):
            return [output_path.split('/')[-1] for output_path in output]

        return output.split('/')[-1]

    def _inputs_match(self, task_inputs, inputs_to_compare):
        """
        Check if inputs_to_compare match the corresponding values in task_inputs.
        Supports subset matching - task_inputs can have additional keys.

        :param task_inputs: Dict of all task inputs (workflow_params)
        :param inputs_to_compare: Dict of inputs to match (can be subset)
        :return: True if all inputs in inputs_to_compare match task_inputs
        """
        for input_name, input_value in inputs_to_compare.items():
            if input_name not in task_inputs:
                return False
            if task_inputs[input_name] != input_value:
                return False
        return True

    def _iter_runs(self, params):
        """
        Yield every run matching the given query params, following the WES
        ListRuns pagination cursor.

        The WES ListRuns endpoint (GET /runs) defaults page_size to 10 and
        returns a next_page_token; without paging, callers silently receive at
        most the newest 10 runs. This helper requests the maximum page_size and
        follows next_page_token until the service returns an empty token ("")
        or omits it, so callers always see the complete result set.

        :param params: Query parameters for the request (e.g. {"filters": ...}).
            The page_size and page_token keys are managed internally and will
            overwrite any values supplied by the caller.
        :return: Generator of run dictionaries.
        """
        # Copy so we don't mutate the caller's dict, then force the max page size.
        base_params = dict(params)
        base_params["page_size"] = self.MAX_PAGE_SIZE
        base_params.pop("page_token", None)

        page_token = None
        while True:
            # Build a fresh dict per request so we never mutate shared state and
            # each request carries exactly its own page_token.
            request_params = dict(base_params)
            if page_token:
                request_params["page_token"] = page_token

            response = self._make_request("GET", "runs", params=request_params)

            yield from response.get("runs", [])

            # The service returns "" (falsy) for next_page_token when the
            # listing is exhausted; it may also omit the key entirely.
            page_token = response.get("next_page_token")
            if not page_token:
                break

    def get_tasks_by_name(
        self, project, task_name=None, workflow=None, inputs_to_compare=None, tasks=None
    ):
        """
        Get all processes/tasks in a project with a specified name

        :param project: The project to search
        :param task_name: The name of the process to search for (if None return all tasks)
        :param workflow: Workflow URL to filter on (if None, do not filter by workflow)
        :param inputs_to_compare: Inputs to compare to ensure task equivalency
        :param tasks: Accepted for interface compatibility with other platforms.
            Ignored by this platform; tasks are always queried from the WES API.
        :return: List of tasks. An empty list means the WES API returned no matching runs.
        :raises requests.RequestException: If the WES API cannot be reached or returns
            an error. This is raised rather than returned as an empty list, so a caller
            cannot mistake an outage for "no matching tasks" and resubmit a job.
        :raises ValueError: If the WES API response cannot be parsed. KeyError and
            TypeError are raised for the same reason.
        """
        try:
            # The ** syntax in Python is called dictionary unpacking.
            # It lets you take the key/value pairs from one dictionary and “spread” them into another.
            tags = {
                "ProjectId": project["project_id"],
                **({"TaskName": task_name} if task_name else {}),
            }

            filters = {
                "tags": tags,
                **({"workflow_url": workflow} if workflow else {}),
            }

            params = {
                "filters": json.dumps(filters)
            }

            matching_tasks = []
            for run in self._iter_runs(params):
                task = WESTask(
                    run_id=run.get("run_id"),
                    name=run.get("name", ""),
                    state=self.STATE_MAP.get(run.get("state", "UNKNOWN"), "Unknown"),
                )
                matching_tasks.append(task)

            if inputs_to_compare:
                matching_tasks_inputs=[]
                for task in matching_tasks:
                    run_details = self._make_request("GET", f"runs/{task.run_id}")
                    workflow_params = run_details.get("request", {}).get("workflow_params", {})
                    if self._inputs_match(workflow_params, inputs_to_compare):
                        matching_tasks_inputs.append(task)
                return matching_tasks_inputs

            return matching_tasks

        except requests.RequestException as e:
            self.logger.error("Failed to get tasks: %s", e)
            raise
        except (ValueError, KeyError, TypeError) as e:
            self.logger.error("Invalid response format for tasks: %s", e)
            raise

    def stage_task_output(self, task, project, output_to_export, output_directory_name):
        """
        DEPRECATED: Use stage_output_files instead

        Prepare/Copy output files of a task for export.

        Note: WES API doesn't have a direct concept of files, so this is a no-op
        """
        self.logger.warning("WES API doesn't support file staging operations")

    def submit_task(self, name, project, workflow, parameters, execution_settings=None):
        """
        Submit a workflow to the GA4GH WES API

        :param name: Name of the task to submit
        :param project: Project to submit the task to
        :param workflow: Workflow to submit (ID, URL or file path to the workflow)
        :param parameters: Parameters for the workflow
        :param execution_settings: Optional dict of WES workflow engine
            parameters. Only networkingMode, configurationName, cacheId,
            workflowVersionName, storageType and storageCapacity are forwarded;
            every other key is ignored, including the use_spot_instance that
            the Platform base class documents.
        :return: WESTask object or None
        """
        if not workflow:
            self.logger.error("Workflow is required")
            return None

        workflow_engine_parameters = {}

        engine_par = [
            "networkingMode",
            "configurationName",
            "cacheId",
            "workflowVersionName",
            "storageType",
            "storageCapacity",
        ]
        for setting in engine_par:
            if execution_settings and setting in execution_settings:
                workflow_engine_parameters[setting] = execution_settings[setting]

        # Prepare the request data
        workflow_type = "CWL"  # Default to CWL
        workflow_type_version = "v1.0"  # Default to v1.0

        # Prepare the request data
        data = {
            "workflow_params": json.dumps(parameters),
            "workflow_type": workflow_type,
            "workflow_type_version": workflow_type_version,
            "workflow_url": str(workflow),
            "tags": json.dumps({
                "ProjectId": project["project_id"],
                "TaskName": name,
            }),
            "workflow_engine_parameters": json.dumps(
                workflow_engine_parameters
            ),
        }

        try:
            response = self._make_request("POST", "runs", data=data)
            run_id = response.get("run_id")

            if not run_id:
                self.logger.error("Failed to submit task: No run_id returned")
                return None

            # Create a WESTask object
            task = WESTask(run_id=run_id, name=name, state="Queued", inputs=parameters)

            return task
        except requests.RequestException as e:
            try:
                # e.response is None when the request never got a reply, and
                # .json() raises when the body is not a JSON object.
                error_details = e.response.json().get('msg')
            except (AttributeError, ValueError):
                error_details = str(e)
            self.logger.error("Failed to submit task: %s", error_details)
            return None
        except (ValueError, KeyError, IOError) as e:
            self.logger.error("Failed to prepare or parse task submission: %s", e)
            return None

    # Project methods
    def create_project(self, project_name, project_description, **kwargs):
        """
        Create a project

        Note: WES API doesn't have a concept of projects, so this creates a virtual project

        :param project_name: Name of the project
        :param project_description: Description of the project
        :param kwargs: Additional arguments for creating a project
        :return: Project object
        """
        project = {
            # "id": str(uuid.uuid4()),
            "name": project_name,
            "description": project_description,
        }
        self.projects[project_name] = project
        return project

    def delete_project_by_name(self, project_name):
        """
        Delete a project on the platform

        Note: WES API doesn't have a concept of projects, so this removes the virtual project
        """
        if project_name in self.projects:
            del self.projects[project_name]
            return True
        return False

    def get_project(self):
        """
        Determine what project we are running in

        Note: WES API doesn't have a concept of projects, so this returns None
        """
        return None

    def get_project_by_name(self, project_name):
        """
        Get a project by its name
        """
        response = requests.get(
            f"{self.ngs360_endpoint}/api/v1/projects/search",
            params={"query": project_name},
            headers=self._auth_headers(),
            timeout=30
        )
        if response.status_code == 200:
            projects = response.json().get("data", [])
            for project in projects:
                if project.get("name") == project_name:
                    return project
        self.logger.error("Project '%s' not found", project_name)
        return None

    def get_project_by_id(self, project_id):
        """
        Get a project by its id

        """
        response = requests.get(
            f"{self.ngs360_endpoint}/api/v1/projects/{project_id}",
            headers=self._auth_headers(),
            timeout=30
        )
        if response.status_code == 200:
            return response.json()

        self.logger.error("Error retrieving project: %s", response.status_code)
        self.logger.error(response.json())
        return None

    def get_project_cost(self, project):
        """
        Return project cost

        Note: WES API doesn't provide cost information, so this returns None
        """
        return None

    def get_project_users(self, project):
        """
        Return a list of user objects associated with a project

        Note: WES API doesn't have a concept of projects, so this returns an empty list
        """
        return []

    def get_projects(self):
        """
        Get list of all projects

        Note: WES API doesn't have a concept of projects, so this returns the virtual projects
        """
        return list(self.projects.values())

    # User methods
    def get_current_user(self):
        """
        Get the currently authenticated user's profile information.

        Note: WES/NGS360 API doesn't have a concept of authenticated users in the
        same way as SevenBridges or Arvados. This redirects to get the user from the NGS360 API.

        :return: Dictionary with user info or None if unavailable
        """
        response = requests.get(
            f"{self.ngs360_endpoint}/api/v1/auth/me",
            headers=self._auth_headers(),
            timeout=30
        )
        if response.status_code == 200:
            userinfo = response.json()
            full_name = userinfo.get('full_name') or ''
            name_parts = full_name.split(' ', 1)
            return {'username': userinfo.get('username'),
                    'first_name': name_parts[0],
                    'last_name': name_parts[1] if len(name_parts) > 1 else '',
                    'email': userinfo.get('email')}
        return None

    def add_user_to_project(self, platform_user, project, permission):
        """
        Add a user to a project on the platform

        Note: WES API doesn't have a concept of projects, so this is a no-op
        """
        self.logger.warning("WES API doesn't support user management")

    def get_user(self, user):
        """
        Get a user object from their (platform) user id or email address

        Note: WES API doesn't have a concept of users, so this returns None
        """
        return None

    @classmethod
    def detect(cls):
        """
        Detect platform we are running on

        Note: This method checks if we're running in a WES environment
        """
        # Check if WES API endpoint is set in environment variables
        wes_api_endpoint = os.environ.get("WES_API_ENDPOINT")
        if wes_api_endpoint:
            return True
        return False
