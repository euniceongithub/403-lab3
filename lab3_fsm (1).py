"""
DCIT 403 – Designing Intelligent Agent
LAB 3: GOALS, EVENTS, AND REACTIVE BEHAVIOR
Disaster Response & Relief Coordination System

Implements:
 - Simulated disaster environment with sensor events
 - RescueAgent with Finite State Machine (FSM) behavior
 - SensorAgent that generates disaster events
 - Goal-based reactive behavior

Framework: SPADE (Smart Python Agent Development Environment)
"""

import asyncio
import random
import spade
from spade.agent import Agent
from spade.behaviour import FSMBehaviour, State, PeriodicBehaviour
from spade.message import Message

# ─────────────────────────────────────────────
# FSM States for RescueAgent
# ─────────────────────────────────────────────
STATE_IDLE      = "IDLE"
STATE_ALERT     = "ALERT"
STATE_ASSESSING = "ASSESSING"
STATE_RESCUING  = "RESCUING"
STATE_REPORTING = "REPORTING"


# ─────────────────────────────────────────────
# Simulated Disaster Environment
# ─────────────────────────────────────────────
class DisasterEnvironment:
    """
    Simulates the physical disaster environment.
    Generates events with a severity level (1–10).
    """
    DISASTER_TYPES = ["Flood", "Earthquake", "Fire", "Landslide"]

    @staticmethod
    def generate_event():
        disaster = random.choice(DisasterEnvironment.DISASTER_TYPES)
        severity = random.randint(1, 10)
        location = f"Zone-{random.choice(['A', 'B', 'C', 'D'])}"
        return {"type": disaster, "severity": severity, "location": location}


# ─────────────────────────────────────────────
# Agent Goals (BDI-style)
# ─────────────────────────────────────────────
class AgentGoals:
    MONITOR_ENVIRONMENT = "Monitor the environment for disaster events"
    ASSESS_DAMAGE       = "Assess damage severity at the disaster site"
    RESCUE_VICTIMS      = "Perform rescue operations to save victims"
    REPORT_STATUS       = "Report operation outcomes to coordinator"


# ─────────────────────────────────────────────
# FSM States Implementation
# ─────────────────────────────────────────────

class IdleState(State):
    """
    Goal: Monitor environment.
    Waits for incoming disaster alerts from SensorAgent.
    Transitions to ALERT on receiving a disaster message.
    """
    async def run(self):
        print(f"[RescueAgent] STATE: IDLE — Goal: {AgentGoals.MONITOR_ENVIRONMENT}")
        msg = await self.receive(timeout=10)
        if msg and msg.get_metadata("performative") == "inform":
            print(f"[RescueAgent] Received alert: {msg.body}")
            self.agent.current_event = msg.body
            self.set_next_state(STATE_ALERT)
        else:
            print("[RescueAgent] No alert received. Staying IDLE.")
            self.set_next_state(STATE_IDLE)


class AlertState(State):
    """
    Goal: Acknowledge and validate the disaster alert.
    Parses the event and decides if severity warrants action.
    Transitions to ASSESSING if severity >= 4, else back to IDLE.
    """
    async def run(self):
        print(f"[RescueAgent] STATE: ALERT — Goal: Evaluate incoming event")
        event = self.agent.current_event
        print(f"[RescueAgent] Event received → {event}")

        # Parse severity from stored event dict
        severity = self.agent.current_severity
        if severity >= 4:
            print(f"[RescueAgent] Severity {severity} is HIGH. Proceeding to assessment.")
            self.set_next_state(STATE_ASSESSING)
        else:
            print(f"[RescueAgent] Severity {severity} is LOW. Returning to IDLE.")
            self.set_next_state(STATE_IDLE)


class AssessingState(State):
    """
    Goal: Assess damage at the disaster site.
    Simulates time taken to evaluate conditions on the ground.
    Transitions to RESCUING if victims detected, else REPORTING.
    """
    async def run(self):
        print(f"[RescueAgent] STATE: ASSESSING — Goal: {AgentGoals.ASSESS_DAMAGE}")
        print("[RescueAgent] Assessing site conditions...")
        await asyncio.sleep(2)  # Simulate assessment time

        victims_detected = random.choice([True, True, False])  # Weighted towards True
        self.agent.victims_detected = victims_detected

        if victims_detected:
            print("[RescueAgent] Victims detected! Initiating rescue protocol.")
            self.set_next_state(STATE_RESCUING)
        else:
            print("[RescueAgent] No victims found. Proceeding to report.")
            self.set_next_state(STATE_REPORTING)


class RescuingState(State):
    """
    Goal: Perform rescue operations.
    Simulates the rescue mission duration.
    Transitions to REPORTING after rescue.
    """
    async def run(self):
        print(f"[RescueAgent] STATE: RESCUING — Goal: {AgentGoals.RESCUE_VICTIMS}")
        severity = self.agent.current_severity
        duration = severity * 0.5  # Higher severity = longer rescue
        print(f"[RescueAgent] Rescue mission started. Estimated duration: {duration:.1f}s")
        await asyncio.sleep(duration)
        rescued = random.randint(1, max(1, severity))
        self.agent.rescued_count = rescued
        print(f"[RescueAgent] Rescue complete. {rescued} victim(s) saved.")
        self.set_next_state(STATE_REPORTING)


class ReportingState(State):
    """
    Goal: Report operation results to coordinator.
    Sends an INFORM message and returns to IDLE.
    """
    async def run(self):
        print(f"[RescueAgent] STATE: REPORTING — Goal: {AgentGoals.REPORT_STATUS}")
        rescued = getattr(self.agent, 'rescued_count', 0)
        event   = getattr(self.agent, 'current_event', 'Unknown event')
        report  = (
            f"REPORT | Event: {event} | "
            f"Victims Rescued: {rescued} | "
            f"Status: {'Success' if rescued > 0 else 'No victims found'}"
        )
        print(f"[RescueAgent] {report}")

        # Send report to CoordinatorAgent (if available)
        msg = Message(to=f"coordinator@{self.agent.jid.domain}")
        msg.set_metadata("performative", "inform")
        msg.body = report
        await self.send(msg)

        # Reset state
        self.agent.rescued_count = 0
        self.set_next_state(STATE_IDLE)


# ─────────────────────────────────────────────
# RescueAgent
# ─────────────────────────────────────────────

class RescueAgent(Agent):
    """
    RescueAgent with FSM behaviour.
    States: IDLE → ALERT → ASSESSING → RESCUING → REPORTING → IDLE
    """

    async def setup(self):
        print(f"[RescueAgent] Starting up: {self.jid}")
        self.current_event    = None
        self.current_severity = 0
        self.victims_detected = False
        self.rescued_count    = 0

        # Build FSM
        fsm = FSMBehaviour()

        # Register states
        fsm.add_state(name=STATE_IDLE,      state=IdleState(),      initial=True)
        fsm.add_state(name=STATE_ALERT,     state=AlertState())
        fsm.add_state(name=STATE_ASSESSING, state=AssessingState())
        fsm.add_state(name=STATE_RESCUING,  state=RescuingState())
        fsm.add_state(name=STATE_REPORTING, state=ReportingState())

        # Register transitions
        fsm.add_transition(source=STATE_IDLE,      dest=STATE_IDLE)
        fsm.add_transition(source=STATE_IDLE,      dest=STATE_ALERT)
        fsm.add_transition(source=STATE_ALERT,     dest=STATE_IDLE)
        fsm.add_transition(source=STATE_ALERT,     dest=STATE_ASSESSING)
        fsm.add_transition(source=STATE_ASSESSING, dest=STATE_RESCUING)
        fsm.add_transition(source=STATE_ASSESSING, dest=STATE_REPORTING)
        fsm.add_transition(source=STATE_RESCUING,  dest=STATE_REPORTING)
        fsm.add_transition(source=STATE_REPORTING, dest=STATE_IDLE)

        self.add_behaviour(fsm)


# ─────────────────────────────────────────────
# SensorAgent – generates disaster events
# ─────────────────────────────────────────────

class SensorAgent(Agent):
    """
    SensorAgent periodically monitors the environment and sends
    disaster event alerts to the RescueAgent via FIPA-ACL INFORM.
    """

    class SensorBehaviour(PeriodicBehaviour):
        async def run(self):
            event = DisasterEnvironment.generate_event()
            msg_body = (
                f"DISASTER_EVENT | Type: {event['type']} | "
                f"Severity: {event['severity']} | "
                f"Location: {event['location']}"
            )
            print(f"\n[SensorAgent] Detected → {msg_body}")

            # Store severity on RescueAgent before sending
            self.agent.rescue_agent_ref.current_severity = event['severity']
            self.agent.rescue_agent_ref.current_event    = msg_body

            msg = Message(to=str(self.agent.rescue_agent_ref.jid))
            msg.set_metadata("performative", "inform")
            msg.body = msg_body
            await self.send(msg)

    async def setup(self):
        print(f"[SensorAgent] Starting up: {self.jid}")
        self.rescue_agent_ref = None  # Set after rescue agent created

    def set_rescue_agent(self, agent):
        self.rescue_agent_ref = agent
        b = self.SensorBehaviour(period=8)
        self.add_behaviour(b)


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────

async def main():
    print("=" * 60)
    print("  DCIT 403 – LAB 3: Goals, Events & Reactive Behavior")
    print("  Disaster Response & Relief Coordination System")
    print("=" * 60)

    XMPP_SERVER = "localhost"

    # Create agents
    rescue_agent = RescueAgent(
        jid=f"rescue@{XMPP_SERVER}",
        password="rescue123"
    )
    sensor_agent = SensorAgent(
        jid=f"sensor@{XMPP_SERVER}",
        password="sensor123"
    )

    # Start RescueAgent
    await rescue_agent.start(auto_register=True)
    print("[Main] RescueAgent started.")

    # Start SensorAgent and link to RescueAgent
    await sensor_agent.start(auto_register=True)
    sensor_agent.set_rescue_agent(rescue_agent)
    print("[Main] SensorAgent started. Monitoring environment every 8 seconds.\n")

    # Run for 60 seconds then stop
    await asyncio.sleep(60)

    await sensor_agent.stop()
    await rescue_agent.stop()
    print("\n[Main] Simulation ended.")


if __name__ == "__main__":
    spade.run(main())
