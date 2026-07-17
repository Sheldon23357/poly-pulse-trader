import type { Metadata, Viewport } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "Poly Pulse Trader",
  description: "本机运行的 Polymarket 5 分钟加密货币预测策略研究与执行台。",
  openGraph: {
    title: "Poly Pulse Trader",
    description: "本机运行的 Polymarket 5 分钟加密货币预测策略研究与执行台。",
    images: ["/og.png"],
  },
  twitter: {
    card: "summary_large_image",
    title: "Poly Pulse Trader",
    description: "本机运行的 Polymarket 5 分钟加密货币预测策略研究与执行台。",
    images: ["/og.png"],
  },
};

export const viewport: Viewport = {
  width: "device-width",
  initialScale: 1,
  maximumScale: 1,
};

export default function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  return (
    <html lang="zh-CN" className="dark" style={{ colorScheme: "dark" }}>
      <body>{children}</body>
    </html>
  );
}
