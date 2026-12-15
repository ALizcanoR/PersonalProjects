using System;

using Skyline.DataMiner.Scripting;
using TelefoniaPorCableKafkaSerialsCount;

/// <summary>
/// DataMiner QAction Class: Cycle Timer Trigger.
/// </summary>
public static class QAction
{
    /// <summary>
    /// The QAction entry point.
    /// </summary>
    /// <param name="protocol">Link with SLProtocol process.</param>
    public static void Run(SLProtocol protocol)
    {
        try
        {
            OntCycleEngine.RunCycle(protocol, CycleExecutionOrigin.Scheduled);
        }
        catch (Exception ex)
        {
            protocol.Log($"QA{protocol.QActionID}|RunCycle|Exception thrown:{Environment.NewLine}{ex}", LogType.Error, LogLevel.NoLogging);
        }
    }
}
