# Research and source audits

This directory holds bounded source surveys, exploratory parsers, and evidence
collected during source evaluation. These files are not part of the production
crawler ConfigMap or scheduled Kubernetes jobs.

Install the research dependencies before running the survey tools:

```powershell
python -m pip install -r research/requirements.txt
python research/source-surveys/crawl-platform-survey.py --help
```

Survey commands may make public-network requests. Evidence archives are kept
under `evidence/`; they are not current production data.
