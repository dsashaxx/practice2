CREATE TABLE public.accounts (
    id integer PRIMARY KEY,
    owner_name text NOT NULL,
    status text NOT NULL
);

CREATE PUBLICATION accounts_pub FOR TABLE public.accounts;

INSERT INTO public.accounts (id, owner_name, status)
VALUES (1, 'Анна', 'active');
