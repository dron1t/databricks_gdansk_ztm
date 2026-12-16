# 19 · Promotion and a data quality dashboard · 40 minutes

**Optional, Free Edition** · Associate CI/CD and monitoring.

Use the same CLI profile, warehouse and dev resources as lessons 16–18. Ensure the lesson 17 quality gate has written `dq_results`. Inspect the course checkout in a Databricks Git folder. Compare its revision with your local checkout before promoting changes.

1. Set target-specific schema variables. From the bundle directory run `databricks bundle validate -t dev` and `databricks bundle validate -t prod`. Resolve substitutions through the configured warehouse and deployed schema.
2. Implement `guard(target, root, force=False)`. Reject tracked or untracked changes for prod unless explicitly forced. Wire this into the promotion entry point before any deployment. The course wrapper enforces this policy. Direct CLI deployments bypass it.
3. Create a dashboard that counts quarantined envelopes over the past day. Use viewer credentials and the same SQL warehouse. Implement `promote()` to validate both targets, deploy dev only, read the deployed job name and dashboard warehouse, and query the dashboard dataset.
4. From the bundle directory try `databricks bundle run -t dev arrivals` to refresh quality results. Review the dashboard, then draft a SQL alert for an unexpected rise in quarantine. Choose recipients and enable notifications only when appropriate.

**Definition of done** is both tests green. Run `pytest tests/lesson_19` and `pytest -m databricks tests/lesson_19 --timeout=1800`. These checks never deploy production. From the repository root, the explicit release command is `python -m lessons.lesson_19.solution prod`. Check the workspace quota and stop dev updates first. Use a protected release job in CI and keep credentials outside Git.
