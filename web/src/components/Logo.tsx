import { cn } from "@/lib/cn";

export function BrandMark({
  className,
  size = 28,
}: {
  className?: string;
  size?: number;
}) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 64 64"
      fill="none"
      className={cn("shrink-0", className)}
      aria-hidden="true"
    >
      <rect
        width="64"
        height="64"
        rx="16"
        className="fill-[#0d1118] dark:fill-[#151923]"
      />
      <rect
        x="1.5"
        y="1.5"
        width="61"
        height="61"
        rx="14.5"
        stroke="url(#lp-logo-stroke)"
        strokeWidth="1.5"
      />
      <path
        d="M18 22.5L32 14.5L46 22.5V39.5L32 47.5L18 39.5V22.5Z"
        stroke="#4C9AFF"
        strokeWidth="2.6"
        strokeLinejoin="round"
      />
      <path
        d="M24 27L32 32L44 24.5"
        stroke="#34D399"
        strokeWidth="2.6"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      <circle cx="32" cy="32" r="3.4" fill="#F1F4F9" />
      <defs>
        <linearGradient
          id="lp-logo-stroke"
          x1="0"
          y1="0"
          x2="64"
          y2="64"
          gradientUnits="userSpaceOnUse"
        >
          <stop stopColor="#4C9AFF" stopOpacity="0.65" />
          <stop offset="1" stopColor="#34D399" stopOpacity="0.3" />
        </linearGradient>
      </defs>
    </svg>
  );
}
