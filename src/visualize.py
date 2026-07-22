import pandas as pd
import matplotlib.pyplot as plt

df = pd.read_csv("output/sales_by_product.csv")
print(df)

fig, axes = plt.subplots(1, 2, figsize=(10, 4))

df.plot(kind="bar", x="product", y="total_amount", ax=axes[0], legend=False)
axes[0].set_title("Total Sales by Product")
axes[0].set_ylabel("Total ($)")

df.plot(kind="bar", x="product", y="avg_amount", ax=axes[1], color="orange", legend=False)
axes[1].set_title("Avg Price by Product")
axes[1].set_ylabel("Avg ($)")

plt.tight_layout()
plt.show()
