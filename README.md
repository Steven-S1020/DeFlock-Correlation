<h1 align="center">
  ALPR Correlations
</h1>

## Background Information:

### What is an ALPR?
- ALPR stands for Automatic License Plate Reader
- ALPRs capture and analyze images of all passing vehicles using AI
- Data like:
    - Make
    - Model
    - Color
    - Cosmetic Damage
    - etc.

### Who cares?
- Collects data on millions of vehicles regardless of whether the driver is suspected of a crime
- Data is stored for long periods of time, creating a record of your location history
- Data from ALPRs have led to wrongful arrests, profiling, and stalking of ex-partners by police officers
- There is no substantial data/research that shows that ALPRs effectively prevent crime
- The main ALPR vendor is Flock Safety, many of their cameras have documented security vulnerabilities that they deny existing


## Research Question:

### Is there a correlation between ALPR total counts and the US Census on a by county level?

## Findings:

Splitting the US into its four regions (MW, NE, W, S), I found the most significant findings in the Midwest region. Using an r package called ``leaps``, I selected a 7-predictor model. This model included these predictors:

*Let me preface this with, that in my opinion the US Census categorizes race/ethnicity in a very confusing way.*

- Population, not Hispanic, American Indian and Alaskan Native
- Population, not Hispanic, some other
- Population, not Hispanic, Asian
- Population of unhoused individuals
- Population of households using foodstamps/SNAP
- Percent, not Hispanic, Asian
- Percent, not Hispanic, some other

This resulted in these model statistics:
| Stat. | Value |
| --- | --- |
| RSS | 33.57 |
| R^2 |  0.82 |
| Adj. R^2 | 0.81 |

To read more about this model's performance against some simpler models and to see some pretty graphs, please read the full report I wrote [here](findings/report/report.pdf).
