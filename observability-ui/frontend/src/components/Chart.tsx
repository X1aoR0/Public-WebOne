import { useEffect, useRef } from "react";
import { BarChart as EChartsBarChart, LineChart } from "echarts/charts";
import {
  GridComponent,
  TitleComponent,
  TooltipComponent
} from "echarts/components";
import * as echarts from "echarts/core";
import { CanvasRenderer } from "echarts/renderers";
import type { CountPoint, TrendPoint } from "../api/types";
import { formatShanghaiTime } from "../utils/time";

echarts.use([EChartsBarChart, LineChart, GridComponent, TitleComponent, TooltipComponent, CanvasRenderer]);

interface BarChartProps {
  title: string;
  data: CountPoint[];
}

interface TrendChartProps {
  title: string;
  data: TrendPoint[];
}

export function BarChart({ title, data }: BarChartProps) {
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (!ref.current) {
      return;
    }
    const chart = echarts.init(ref.current);
    chart.setOption({
      title: { text: title, left: 8, top: 8, textStyle: { fontSize: 13, fontWeight: 600 } },
      grid: { left: 48, right: 18, top: 48, bottom: 42 },
      tooltip: { trigger: "axis" },
      xAxis: { type: "category", data: data.map((item) => item.name), axisLabel: { interval: 0, rotate: 20 } },
      yAxis: { type: "value" },
      series: [{ type: "bar", data: data.map((item) => item.count), itemStyle: { color: "#2563eb" } }]
    });
    const resize = () => chart.resize();
    window.addEventListener("resize", resize);
    return () => {
      window.removeEventListener("resize", resize);
      chart.dispose();
    };
  }, [data, title]);

  return <div className="chart" ref={ref} />;
}

export function TrendChart({ title, data }: TrendChartProps) {
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (!ref.current) {
      return;
    }
    const chart = echarts.init(ref.current);
    chart.setOption({
      title: { text: title, left: 8, top: 8, textStyle: { fontSize: 13, fontWeight: 600 } },
      grid: { left: 48, right: 18, top: 48, bottom: 42 },
      tooltip: { trigger: "axis" },
      xAxis: { type: "category", data: data.map((item) => formatShanghaiTime(item.minute)) },
      yAxis: { type: "value" },
      series: [
        {
          type: "line",
          smooth: true,
          data: data.map((item) => item.count),
          symbolSize: 5,
          lineStyle: { color: "#0f766e", width: 2 },
          itemStyle: { color: "#0f766e" },
          areaStyle: { color: "rgba(15, 118, 110, 0.12)" }
        }
      ]
    });
    const resize = () => chart.resize();
    window.addEventListener("resize", resize);
    return () => {
      window.removeEventListener("resize", resize);
      chart.dispose();
    };
  }, [data, title]);

  return <div className="chart" ref={ref} />;
}
