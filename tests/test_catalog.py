"""Form parser on a minimal SurveyCTO-style HTML fragment."""
from rtv_pipeline.catalog import parse_form

HTML = """
<table><tbody>
<tr class="gray entryRow"><td colspan="3"><span>Intro</span></td></tr>
<tr class="gray entryRow">
  <td><table><tr><td class="fieldCell"><span>district <span class="required">(required)</span></span></td></tr></table></td>
  <td class="questionCell">Select which district you're in</td>
  <td><table class="table table-bordered"><tbody>
    <tr><td></td><td>1</td><td><span>Kyenjojo</span></td></tr>
    <tr><td></td><td>2</td><td><span>Kagadi</span></td></tr>
  </tbody></table></td>
</tr>
<tr class="entryRow">
  <td><table><tr><td class="fieldCell"><span>hhid_2</span></td></tr></table></td>
  <td class="questionCell">Enter the household ID <p class="hint">e.g BIT-BUG-ALIT-SINO</p></td>
  <td class="answerCell"></td>
</tr>
</tbody></table>
"""


def test_parse_form_fields_choices_and_hints(tmp_path):
    path = tmp_path / "form.html"
    path.write_text(HTML, encoding="utf-8")
    variables, choices = parse_form(path, "baseline")

    by_name = {v["field_name"]: v for v in variables}
    assert set(by_name) == {"district", "hhid_2"}
    assert by_name["district"]["is_required"] is True
    assert by_name["district"]["is_coded"] is True and by_name["district"]["n_choices"] == 2
    assert by_name["district"]["form_group"] == "Intro"
    assert by_name["hhid_2"]["hint"] == "e.g BIT-BUG-ALIT-SINO"
    assert by_name["hhid_2"]["field_label"] == "Enter the household ID"
    assert [(c["code"], c["label"]) for c in choices] == [("1", "Kyenjojo"), ("2", "Kagadi")]


def test_apostrophes_are_seed_safe(tmp_path):
    path = tmp_path / "form.html"
    path.write_text(HTML, encoding="utf-8")
    variables, _ = parse_form(path, "baseline")
    label = next(v["field_label"] for v in variables if v["field_name"] == "district")
    assert "'" not in label and "’" in label
