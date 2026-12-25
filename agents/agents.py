from agents.base import BaseAgent

class ObserverAgent(BaseAgent):
    name = "observer"
    def handle(self, request):
        return {"trace_id": request.get("trace_id"), "agent": self.name, "status": "ok", "data": {"observed": True}}

class InvestigatorAgent(BaseAgent):
    name = "investigator"
    def handle(self, request):
        ctx = request.get("context", {})
        tools = []
        if ctx.get("source") == "usgs" or ctx.get("entity_type") == "usgs_event":
            tools += ["get_usgs_events", "get_nearby_events", "get_correlations", "get_predictions"]
        elif ctx.get("source") == "gdacs":
            tools += ["get_gdacs_events", "get_correlations"]
        else:
            tools += ["get_predictions", "get_features"]
        # dedup
        tools = list(dict.fromkeys(tools))
        return {"trace_id": request.get("trace_id"), "agent": self.name, "status": "ok", "data": {"tools": tools, "investigated": True}}

class AnalyticsAgent(BaseAgent):
    name = "analytics"
    def handle(self, request):
        conf = request.get("data", {}).get("confidence", 0.5)
        explanation = request.get("data", {}).get("explanation", "analysis complete")
        return {"trace_id": request.get("trace_id"), "agent": self.name, "status": "ok", "data": {"analytics": True, "confidence": conf, "explanation": explanation}}

class CriticAgent(BaseAgent):
    name = "critic"
    def handle(self, request):
        data = request.get("data", {})
        conf = data.get("confidence", 0.5)
        requires_human = conf < 0.6
        decision = "pending_human" if requires_human else "approved"
        return {"trace_id": request.get("trace_id"), "agent": self.name, "status": "ok", "data": {"approved": not requires_human, "requires_human": requires_human, "decision": decision}}
