/**
 * Kafka Client SDK Metrics Widgets
 * Surfaces Java Kafka client built-in JMX metrics published to CloudWatch.
 */

import { Duration } from 'aws-cdk-lib';
import { GraphWidget, Metric, Statistic, TextWidget, Row } from 'aws-cdk-lib/aws-cloudwatch';
import { DeploymentConfig } from '../../lib/config-types-and-helpers';
import { Config } from '../../lib/config';

const NAMESPACE = 'MSKExpress/Kafka';
const COLORS = ['#1f77b4', '#ff7f0e', '#2ca02c', '#d62728', '#9467bd', '#8c564b'];

function svcMetric(metricName: string, serviceIndex: number, label: string, color: string): Metric {
  return new Metric({
    namespace: NAMESPACE,
    metricName,
    dimensionsMap: {
      Service: `${Config.envPrefix}-${Config.appPrefix}-service-${serviceIndex}`,
      Environment: 'production',
    },
    statistic: Statistic.AVERAGE,
    period: Duration.minutes(1),
    label,
    color,
  });
}

function metricsForAllServices(metricName: string, deploymentConfig: DeploymentConfig): Metric[] {
  return deploymentConfig.services.map((_, i) =>
    svcMetric(metricName, i, `Service-${i}`, COLORS[i % COLORS.length])
  );
}

function graph(title: string, metricName: string, deploymentConfig: DeploymentConfig, width = 8): GraphWidget {
  return new GraphWidget({
    title,
    width,
    height: 6,
    left: metricsForAllServices(metricName, deploymentConfig),
  });
}

export class KafkaClientWidgets {

  static createSectionHeader(): TextWidget {
    return new TextWidget({
      markdown: `## ⚙️ Kafka Client SDK Metrics (Java Producer & Consumer Internals)`,
      width: 24,
      height: 1,
    });
  }

  static createRows(deploymentConfig: DeploymentConfig): Row[] {
    return [
      // Row 1: Producer performance
      new Row(
        graph('Record Send Rate', 'Kafka/RecordSendRate', deploymentConfig),
        graph('Record Error Rate', 'Kafka/RecordErrorRate', deploymentConfig),
        graph('Batch Size Avg (bytes)', 'Kafka/BatchSizeAvg', deploymentConfig),
      ),
      // Row 2: Producer resources + broker latency
      new Row(
        graph('Buffer Available Bytes', 'Kafka/BufferAvailableBytes', deploymentConfig),
        graph('Request Latency Avg (ms)', 'Kafka/RequestLatencyAvg', deploymentConfig),
        graph('Records Consumed Rate', 'Kafka/RecordsConsumedRate', deploymentConfig),
      ),
      // Row 3: Consumer health + stability
      new Row(
        graph('Consumer Lag Max (offsets)', 'Kafka/RecordsLagMax', deploymentConfig),
        graph('Commit Rate', 'Kafka/CommitRate', deploymentConfig),
        graph('Rebalance Total', 'Kafka/RebalanceTotal', deploymentConfig),
      ),
      // Row 4: Rebalance latency (wider for detail)
      new Row(
        graph('Rebalance Latency Avg (ms)', 'Kafka/RebalanceLatencyAvg', deploymentConfig, 12),
      ),
    ];
  }
}
