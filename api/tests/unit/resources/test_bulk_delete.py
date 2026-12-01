from werkzeug.exceptions import Conflict

from resources.base.documents import failure_reason


def test_http_errors_report_their_description_without_the_status_prefix():
    reason = failure_reason(Conflict("Function 'Techniek' is still assigned"))

    assert reason == "Function 'Techniek' is still assigned"


def test_other_errors_report_their_message():
    assert failure_reason(ValueError("boom")) == "boom"
