import os
import tempfile

import jsonschema
import pytest
import yaml

from probe_scraper.parsers.repositories import RepositoriesParser


def write_to_temp_file(data):
    fd, path = tempfile.mkstemp()
    with os.fdopen(fd, "w") as tmp:
        tmp.write(yaml.dump(data))
    return path


@pytest.fixture
def parser():
    return RepositoriesParser()


@pytest.fixture
def incorrect_repos_file():
    data = {
        "some-repo": {
            # missing `notification_emails`
            "app_id": "mobile-metrics-example",
            "description": "foo",
            "url": "www.github.com/fbertsch/mobile-metrics-example",
            "metrics_files": ["metrics.yaml"],
        }
    }

    return write_to_temp_file(data)


@pytest.fixture
def correct_repos_file():
    data = {
        "test-repo": {
            "app_id": "mobile-metrics-example",
            "description": "foo",
            "channel": "release",
            "url": "www.github.com/fbertsch/mobile-metrics-example",
            "notification_emails": ["frank@mozilla.com"],
            "metrics_files": ["metrics.yaml"],
        }
    }

    return write_to_temp_file(data)


@pytest.fixture
def invalid_release_channel_file():
    data = {
        "test-repo": {
            "app_id": "mobile-metrics-example",
            "description": "foo",
            "channel": "releaze",
            "url": "www.github.com/fbertsch/mobile-metrics-example",
            "notification_emails": ["frank@mozilla.com"],
            "metrics_files": ["metrics.yaml"],
        }
    }

    return write_to_temp_file(data)


def test_repositories(parser):
    parser.validate()


def test_repositories_parser_incorrect(parser, incorrect_repos_file):
    with pytest.raises(jsonschema.exceptions.ValidationError):
        parser.validate(incorrect_repos_file)


def test_repositories_parser_invalid_channel(parser, invalid_release_channel_file):
    with pytest.raises(jsonschema.exceptions.ValidationError):
        parser.validate(invalid_release_channel_file)


def test_start_date(parser):
    data = {
        "version": "2",
        "applications": [
            {
                "app_name": "example",
                "canonical_app_name": "Example",
                "app_description": "Example app",
                "url": "https://example.com/app",
                "notification_emails": ["nobody@example.com"],
                "start_date": "2020-09-21",
                "channels": [
                    {"v1_name": "example", "app_id": "example"},
                    {
                        "v1_name": "example-beta",
                        "app_id": "example.beta",
                        "start_date": "2020-09-21 13:35:00",
                    },
                ],
            }
        ],
        "libraries": [],
    }
    repos = parser.parse(write_to_temp_file(data))
    assert repos[0].start_date == "2020-09-21"
    assert repos[1].start_date == "2020-09-21 13:35:00"

    for invalid in ("yesterday", "2025-02-29", "2020-09-21 24:00:00"):
        data["applications"][0]["start_date"] = invalid
        with pytest.raises(jsonschema.exceptions.ValidationError):
            parser.validate(write_to_temp_file(data))


def test_repositories_class(parser, correct_repos_file):
    repos = parser.parse(correct_repos_file)

    assert len(repos) == 1
    assert set(repos[0].get_metrics_file_paths()) == {"metrics.yaml"}
    assert repos[0].to_dict() == {
        "app_id": "mobile-metrics-example",
        "channel": "release",
        "dependencies": [],
        "deprecated": False,
        "description": "foo",
        "metrics_file_paths": ["metrics.yaml"],
        "name": "test-repo",
        "notification_emails": ["frank@mozilla.com"],
        "ping_file_paths": [],
        "prototype": False,
        "tag_file_paths": [],
        "url": "www.github.com/fbertsch/mobile-metrics-example",
        "skip_documentation": False,
        "moz_pipeline_metadata_defaults": {},
        "moz_pipeline_metadata": {},
    }
