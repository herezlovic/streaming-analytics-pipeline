"""Real-Time Vehicle Analytics Dashboard — Plotly Dash, auto-refresh 3s."""
import os, requests
import dash
from dash import Input, Output, dcc, html
import plotly.graph_objects as go

API_BASE_URL = os.getenv("API_BASE_URL", "http://localhost:5000")
app = dash.Dash(__name__, title="Vehicle Streaming Analytics")
COLORS = {"bg":"#0d1117","card":"#161b22","border":"#30363d","text":"#e6edf3",
          "muted":"#8b949e","green":"#3fb950","yellow":"#d29922","red":"#f85149",
          "blue":"#58a6ff","purple":"#bc8cff"}
card = {"backgroundColor":COLORS["card"],"border":f"1px solid {COLORS['border']}",
        "borderRadius":"8px","padding":"20px","marginBottom":"16px"}

app.layout = html.Div(style={"backgroundColor":COLORS["bg"],"minHeight":"100vh","fontFamily":"monospace","color":COLORS["text"]},children=[
    dcc.Interval(id="interval", interval=3000, n_intervals=0),
    html.Div(style={"padding":"24px 32px","borderBottom":f"1px solid {COLORS['border']}"},children=[
        html.H1("🚗 Real-Time Vehicle Analytics", style={"margin":0,"fontSize":"24px","color":COLORS["blue"]}),
        html.P("Kafka → Spark Streaming → Redis → Dashboard", style={"margin":"4px 0 0","color":COLORS["muted"],"fontSize":"13px"}),
    ]),
    html.Div(style={"padding":"24px 32px"},children=[
        html.Div(style={"display":"grid","gridTemplateColumns":"repeat(4,1fr)","gap":"16px","marginBottom":"24px"},
            children=[html.Div(id="kpi-cities",style=card),html.Div(id="kpi-vehicles",style=card),
                      html.Div(id="kpi-avg-speed",style=card),html.Div(id="kpi-anomalies",style=card)]),
        html.Div(style={"display":"grid","gridTemplateColumns":"1fr 1fr","gap":"16px","marginBottom":"16px"},children=[
            html.Div(style=card,children=[html.H3("Avg Speed by City",style={"margin":"0 0 16px","fontSize":"14px","color":COLORS["muted"]}),dcc.Graph(id="chart-speed",config={"displayModeBar":False})]),
            html.Div(style=card,children=[html.H3("Anomaly Types",style={"margin":"0 0 16px","fontSize":"14px","color":COLORS["muted"]}),dcc.Graph(id="chart-anomaly",config={"displayModeBar":False})]),
        ]),
        html.Div(style=card,children=[html.H3("Recent Anomaly Events",style={"margin":"0 0 16px","fontSize":"14px","color":COLORS["muted"]}),html.Div(id="anomaly-table")]),
    ]),
])

def fetch(ep):
    try: return requests.get(f"{API_BASE_URL}{ep}", timeout=3).json()
    except: return {}

def kpi_card(label, value, color=None):
    return html.Div([html.P(label,style={"margin":0,"fontSize":"12px","color":COLORS["muted"]}),
                     html.H2(str(value),style={"margin":"8px 0 0","fontSize":"32px","color":color or COLORS["text"]})])

def dark_layout():
    return {"paper_bgcolor":"rgba(0,0,0,0)","plot_bgcolor":"rgba(0,0,0,0)",
            "font":{"color":COLORS["text"],"family":"monospace"},"margin":{"t":10,"b":40,"l":40,"r":10},
            "xaxis":{"gridcolor":COLORS["border"]},"yaxis":{"gridcolor":COLORS["border"]}}

@app.callback(Output("kpi-cities","children"),Output("kpi-vehicles","children"),
              Output("kpi-avg-speed","children"),Output("kpi-anomalies","children"),Input("interval","n_intervals"))
def update_kpis(_):
    d = fetch("/api/metrics/overview")
    return (kpi_card("Active Cities",d.get("active_cities","–"),COLORS["blue"]),
            kpi_card("Total Vehicles",d.get("total_vehicles","–"),COLORS["green"]),
            kpi_card("Avg Speed (km/h)",d.get("global_avg_speed","–"),COLORS["yellow"]),
            kpi_card("Total Anomalies",d.get("total_anomalies","–"),COLORS["red"]))

@app.callback(Output("chart-speed","figure"),Input("interval","n_intervals"))
def update_speed(_):
    data = fetch("/api/cities/all/stats")
    if not data: return go.Figure(layout=dark_layout())
    cities = list(data.keys())
    fig = go.Figure()
    fig.add_trace(go.Bar(name="Avg Speed",x=cities,y=[float(data[c].get("avg_speed",0)) for c in cities],marker_color=COLORS["blue"]))
    fig.add_trace(go.Bar(name="Max Speed",x=cities,y=[float(data[c].get("max_speed",0)) for c in cities],marker_color=COLORS["purple"],opacity=0.7))
    fig.update_layout(**dark_layout(),barmode="group")
    return fig

@app.callback(Output("chart-anomaly","figure"),Input("interval","n_intervals"))
def update_anomaly(_):
    counts = fetch("/api/anomalies/summary").get("anomaly_type_counts",{})
    if not counts: return go.Figure(layout=dark_layout())
    fig = go.Figure(go.Pie(labels=list(counts.keys()),values=list(counts.values()),hole=0.4,
        marker_colors=[COLORS["red"],COLORS["yellow"],COLORS["blue"],COLORS["purple"],COLORS["green"]]))
    fig.update_layout(**dark_layout())
    return fig

@app.callback(Output("anomaly-table","children"),Input("interval","n_intervals"))
def update_table(_):
    events = fetch("/api/anomalies?limit=10").get("anomalies",[])
    if not events: return html.P("No anomalies yet.",style={"color":COLORS["muted"]})
    header = html.Tr([html.Th(h,style={"padding":"8px 12px","color":COLORS["muted"],"textAlign":"left","fontSize":"12px"}) for h in ["Vehicle ID","City","Speed","Anomaly Types","Timestamp"]])
    rows = [html.Tr([html.Td(ev.get("vehicle_id",""),style={"padding":"8px 12px","color":COLORS["blue"]}),
                     html.Td(ev.get("city",""),style={"padding":"8px 12px"}),
                     html.Td(f"{ev.get('speed',0):.1f}",style={"padding":"8px 12px","color":COLORS["yellow"]}),
                     html.Td(ev.get("anomaly_types",""),style={"padding":"8px 12px","color":COLORS["red"]}),
                     html.Td(str(ev.get("timestamp",""))[:19],style={"padding":"8px 12px","color":COLORS["muted"]})]) for ev in events]
    return html.Table([html.Thead(header),html.Tbody(rows)],style={"width":"100%","borderCollapse":"collapse"})

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050, debug=False)
