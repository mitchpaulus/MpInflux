using MpInflux;

namespace Tests;

public class Tests
{
    [Test]
    public async Task Test1()
    {
        var input =
            "Fidelity WLK\n2022-09-01\n2023-09-22\n15\n/Fidelity Westlake-Grapevine ES/Trends/TDW/TDW 4th Floor E Wing/AHU_4A1/SA1_FL\n";
        var output = await Program.GetOutput(input, Tz.Utc);
    }

    [TestCase("2024-01-15", Tz.Utc, "2024-01-15")]
    [TestCase("2024-01-15", Tz.Cst, "2024-01-15T06:00:00Z")] // Standard time, UTC-6
    [TestCase("2024-07-15", Tz.Cst, "2024-07-15T05:00:00Z")] // Daylight time, UTC-5
    public void RangeTimeTest(string date, Tz tz, string expected)
    {
        Assert.That(Program.RangeTime(DateTime.Parse(date), tz), Is.EqualTo(expected));
    }
}
