# Includes

## One object

```{literalinclude} ../_examples/orders.py
:language: python
:pyobject: Order
```

The order is immutable.

## Whole file

```{literalinclude} /_examples/orders.py
````

Text after the file.

## Shown, not included

````markdown
```{literalinclude} nowhere.py
```
````

## Text with a fence

  ~~~{literalinclude} ../_examples/note.txt
  :language: markdown
  ~~~
