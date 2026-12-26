"""Agent registry."""
from agents.agents import ObserverAgent, InvestigatorAgent, AnalyticsAgent, CriticAgent

AGENTS = {
    "observer": ObserverAgent(),
    "investigator": InvestigatorAgent(),
    "analytics": AnalyticsAgent(),
    "critic": CriticAgent(),
}
